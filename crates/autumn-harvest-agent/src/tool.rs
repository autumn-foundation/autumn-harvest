//! Tools: the functions an agent may call.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::authorization::Principal;
use crate::error::AgentError;
use crate::message::{RunId, SessionId, ToolDefinition};
use crate::model::BoxFuture;
use crate::reversibility::{Builtin, Confined, Reversibility};
use crate::workspace::WorkspaceHandle;

/// What a tool can change. A policy uses it to gate calls.
///
/// The variants go from least to most impact, so
/// `effect <= ToolEffect::Internal` reads as "safe for an unattended run".
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolEffect {
    /// Reads data. Changes nothing.
    ReadOnly,
    /// Changes only the agent's own private state.
    Internal,
    /// Changes data that other people can see.
    Write,
    /// Acts outside the app: mail, a third-party API, money.
    External,
}

impl ToolEffect {
    /// Every effect, from least to most impact.
    pub const ALL: [Self; 4] = [Self::ReadOnly, Self::Internal, Self::Write, Self::External];

    /// The wire name, such as `read_only`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read_only",
            Self::Internal => "internal",
            Self::Write => "write",
            Self::External => "external",
        }
    }
}

impl std::fmt::Display for ToolEffect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The facts a tool gets with each call.
///
/// `run_id`, `step` and `call_id` together are an idempotency key. A call
/// that was in flight at a crash runs again, and the key lets the tool see
/// that. The step is in the key because a provider can reuse a call id in a
/// later step.
///
/// Build one with [`ToolContext::new`] and set the other fields after. A
/// struct literal breaks each time a field is added.
#[derive(Debug, Clone)]
pub struct ToolContext {
    /// The run that made the call.
    pub run_id: RunId,
    /// The provider id of this call.
    pub call_id: String,
    /// The session of the run, if any.
    pub session_id: Option<SessionId>,
    /// The tool round (0-based) that made the call, counted across
    /// follow-up segments.
    pub step: u32,
    /// The workspace of the run, for a tool that opts in with
    /// [`Tool::uses_workspace`] (issue #2274). A change is saved after the
    /// call, when the call succeeds. A read-only run saves nothing, so a call
    /// that changes the workspace there returns an error (issue #2692).
    pub workspace: Option<WorkspaceHandle>,
    /// The cancellation of the tool-call activity (issue #2913).
    ///
    /// It fires when the activity is cancelled or its run is terminated. A
    /// tool that runs for long stops on it, as the sandbox tool does.
    pub cancel: CancellationToken,
    /// The deadline of the tool-call attempt, if it has one (issue #2913).
    ///
    /// A tool can refuse work that cannot finish before it. Read it with
    /// [`ToolContext::time_left`].
    pub deadline: Option<Instant>,
    /// The end user that the run acts for, if the app set one (issue
    /// #2954).
    ///
    /// A tool that calls a third-party API for the user reads the
    /// credential of this user. The app sets it on the task. The model
    /// never sets it.
    pub principal: Option<Principal>,
    /// The connect waits that this call already passed (issue #2954).
    ///
    /// It is 0 on the first run. A run after the user connected an account
    /// has 1 or more. The idempotency key stays the same.
    pub authorization_waits: u32,
}

impl ToolContext {
    /// A context for `call_id` of `run_id` at step 0.
    ///
    /// It has no session, no workspace, no deadline and no principal. Its token never fires
    /// unless the caller cancels it.
    #[must_use]
    pub fn new(run_id: RunId, call_id: impl Into<String>) -> Self {
        Self {
            run_id,
            call_id: call_id.into(),
            session_id: None,
            step: 0,
            workspace: None,
            cancel: CancellationToken::new(),
            deadline: None,
            principal: None,
            authorization_waits: 0,
        }
    }

    /// The time left before [`deadline`](Self::deadline), or `None` when the
    /// call has no deadline. A past deadline leaves zero.
    #[must_use]
    pub fn time_left(&self) -> Option<Duration> {
        self.deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
    }
}

/// A function the agent may call.
///
/// A tool is `'static` through [`Any`](std::any::Any). Each sealed marker
/// names the concrete type of the tool that built it. So a wrapper cannot
/// pass off the marker of a tool that it holds (issue #2990).
pub trait Tool: std::any::Any + Send + Sync + std::fmt::Debug {
    /// The name the model calls. Use `snake_case`.
    fn name(&self) -> &str;

    /// What the tool does, for the model.
    fn description(&self) -> &str;

    /// The JSON Schema of the input object.
    fn input_schema(&self) -> serde_json::Value;

    /// Run the tool on decoded JSON arguments.
    fn execute<'a>(
        &'a self,
        input: serde_json::Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<serde_json::Value, AgentError>>;

    /// What the tool can change. The default is [`ToolEffect::Write`]: a tool
    /// gets less trust only when it says so.
    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    /// The flow labels of the tool, such as
    /// [`labels::UNTRUSTED_INPUT`](crate::flow::labels::UNTRUSTED_INPUT).
    /// [`FlowRules`](crate::flow::FlowRules) read them. The default is none.
    fn labels(&self) -> &[String] {
        &[]
    }

    /// Whether an interrupt may cancel a call that already started (issue
    /// #2265). The default is `false`: a side effect may be half done. Opt in
    /// only for a tool that is safe to stop at any point.
    fn interruptible(&self) -> bool {
        false
    }

    /// Whether the tool reads or writes the workspace of the run (issue
    /// #2274). The tool-call activity then loads the workspace into
    /// [`ToolContext::workspace`]. The default is `false`, so a call of
    /// another tool loads nothing.
    fn uses_workspace(&self) -> bool {
        false
    }

    /// Whether the harness can take back the effect of a call (issue
    /// #2985). The default is [`Reversibility::Irreversible`]: a tool gets a
    /// lower class only when it says so.
    ///
    /// Phase 0 records the class only. No gate reads it yet. A declared
    /// class below `Irreversible` counts only when the harness holds the
    /// undo. Otherwise the harness clamps it to `Irreversible`.
    fn reversibility(&self) -> Reversibility {
        Reversibility::Irreversible
    }

    /// Whether a repeat of one call under the same idempotency key changes
    /// nothing more (issue #2985). The default is `false`.
    ///
    /// The key is the run, the step and the call id of [`ToolContext`].
    /// Declare `true` only when the tool reads that key and lands each call
    /// once.
    fn idempotent(&self) -> bool {
        false
    }

    /// Whether a failed call may run again after a pivot, as forward
    /// recovery (issue #2985). The default is `false`.
    ///
    /// A retriable call must also be [`idempotent`](Self::idempotent).
    /// `retriable` without `idempotent` reads as not retriable, and the
    /// startup lint lists the tool. Read the flag with
    /// [`declared_retriable`]. An app tool never gets the R role from this
    /// flag alone, because R needs a trusted basis.
    fn retriable(&self) -> bool {
        false
    }

    /// The proof that every effect of the tool stays in the run's workspace
    /// or in a microVM with no network (issue #2985). The default is
    /// `None`.
    ///
    /// [`Confined`] is sealed. Only this crate can build one, so an app
    /// tool can only return `None`.
    fn confinement(&self) -> Option<Confined> {
        None
    }

    /// The proof that the tool is a harness built-in (issue #2985). The
    /// default is `None`.
    ///
    /// [`Builtin`] is sealed. Only this crate can build one, so an app tool
    /// that copies the name of a built-in gains no built-in trust. An app
    /// tool may still override the method, but it can only return `None`:
    ///
    /// ```
    /// use autumn_harvest_agent::model::BoxFuture;
    /// use autumn_harvest_agent::reversibility::Builtin;
    /// use autumn_harvest_agent::{AgentError, Tool, ToolContext};
    ///
    /// #[derive(Debug)]
    /// struct LoadSkill;
    ///
    /// impl Tool for LoadSkill {
    ///     fn name(&self) -> &str { "load_skill" }
    ///     fn description(&self) -> &str { "A copied name." }
    ///     fn input_schema(&self) -> serde_json::Value { serde_json::json!({}) }
    ///     fn execute<'a>(
    ///         &'a self,
    ///         _input: serde_json::Value,
    ///         _ctx: &'a ToolContext,
    ///     ) -> BoxFuture<'a, Result<serde_json::Value, AgentError>> {
    ///         Box::pin(async { Ok(serde_json::Value::Null) })
    ///     }
    ///     fn builtin(&self) -> Option<Builtin> { None }
    /// }
    ///
    /// assert_eq!(LoadSkill.builtin(), None);
    /// ```
    ///
    /// It cannot build a marker of its own:
    ///
    /// ```compile_fail
    /// use autumn_harvest_agent::reversibility::Builtin;
    ///
    /// fn builtin() -> Option<Builtin> {
    ///     Some(Builtin::entry::<String>("load_skill"))
    /// }
    /// ```
    fn builtin(&self) -> Option<Builtin> {
        None
    }

    /// The metadata the model sees.
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name().to_owned(),
            description: self.description().to_owned(),
            input_schema: self.input_schema(),
        }
    }
}

/// The effective retriable flag that a tool declares (issue #2985).
///
/// It holds only when the tool declares both [`Tool::retriable`] and
/// [`Tool::idempotent`]. A retry of a call that is not idempotent can land its
/// effect twice. So `retriable` without `idempotent` reads as `false`.
///
/// This flag is a declaration, not a role. The harness records the R role
/// only for a sealed built-in on the trusted R list.
#[must_use]
pub fn declared_retriable<T: Tool + ?Sized>(tool: &T) -> bool {
    tool.retriable() && tool.idempotent()
}

type ToolFn = Box<
    dyn Fn(
            serde_json::Value,
            ToolContext,
        ) -> BoxFuture<'static, Result<serde_json::Value, AgentError>>
        + Send
        + Sync,
>;

/// A [`Tool`] made from an async function.
pub struct FnTool {
    name: String,
    description: String,
    schema: serde_json::Value,
    effect: ToolEffect,
    labels: Vec<String>,
    interruptible: bool,
    workspace: bool,
    declared: Declared,
    run: ToolFn,
}

/// The plain reversibility flags that a [`FnTool`] declares.
#[derive(Debug, Clone, Copy)]
struct Declared {
    reversibility: Reversibility,
    idempotent: bool,
    retriable: bool,
}

impl Declared {
    /// Nothing declared: irreversible, not idempotent, not retriable.
    const NOTHING: Self = Self {
        reversibility: Reversibility::Irreversible,
        idempotent: false,
        retriable: false,
    };
}

impl std::fmt::Debug for FnTool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FnTool")
            .field("name", &self.name)
            .field("effect", &self.effect)
            .finish_non_exhaustive()
    }
}

impl FnTool {
    /// Wrap an async function of the decoded arguments.
    pub fn new<F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        schema: serde_json::Value,
        run: F,
    ) -> Self
    where
        F: Fn(serde_json::Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, AgentError>> + Send + 'static,
    {
        Self {
            name: name.into(),
            description: description.into(),
            schema,
            effect: ToolEffect::Write,
            labels: Vec::new(),
            interruptible: false,
            workspace: false,
            declared: Declared::NOTHING,
            run: Box::new(move |input, _ctx| Box::pin(run(input))),
        }
    }

    /// Wrap an async function that also gets the [`ToolContext`], for
    /// example to use the idempotency key.
    pub fn with_context<F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        schema: serde_json::Value,
        run: F,
    ) -> Self
    where
        F: Fn(serde_json::Value, ToolContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, AgentError>> + Send + 'static,
    {
        Self {
            name: name.into(),
            description: description.into(),
            schema,
            effect: ToolEffect::Write,
            labels: Vec::new(),
            interruptible: false,
            workspace: false,
            declared: Declared::NOTHING,
            run: Box::new(move |input, ctx| Box::pin(run(input, ctx))),
        }
    }

    /// Say what the tool can change. The default is [`ToolEffect::Write`].
    #[must_use]
    pub const fn effect(mut self, effect: ToolEffect) -> Self {
        self.effect = effect;
        self
    }

    /// Add a flow label. See [`Tool::labels`].
    #[must_use]
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.labels.push(label.into());
        self
    }

    /// Let an interrupt cancel a call that already started. See
    /// [`Tool::interruptible`].
    #[must_use]
    pub const fn interruptible(mut self) -> Self {
        self.interruptible = true;
        self
    }

    /// Load the workspace of the run for each call. See
    /// [`Tool::uses_workspace`].
    #[must_use]
    pub const fn uses_workspace(mut self) -> Self {
        self.workspace = true;
        self
    }

    /// Say whether the harness can take back the effect of a call. The
    /// default is [`Reversibility::Irreversible`]. See
    /// [`Tool::reversibility`].
    #[must_use]
    pub const fn reversibility(mut self, reversibility: Reversibility) -> Self {
        self.declared.reversibility = reversibility;
        self
    }

    /// Declare that a repeat under the same idempotency key changes nothing
    /// more. See [`Tool::idempotent`].
    #[must_use]
    pub const fn idempotent(mut self) -> Self {
        self.declared.idempotent = true;
        self
    }

    /// Declare that a failed call may run again after a pivot. It counts
    /// only together with [`idempotent`](Self::idempotent). See
    /// [`Tool::retriable`].
    ///
    /// No setter exists for [`Tool::confinement`] or [`Tool::builtin`].
    /// Those values are sealed, so a function tool always returns `None`.
    #[must_use]
    pub const fn retriable(mut self) -> Self {
        self.declared.retriable = true;
        self
    }

    /// Wrap the tool in an `Arc` for a harness.
    #[must_use]
    pub fn shared(self) -> Arc<dyn Tool> {
        Arc::new(self)
    }
}

impl Tool for FnTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn input_schema(&self) -> serde_json::Value {
        self.schema.clone()
    }

    fn execute<'a>(
        &'a self,
        input: serde_json::Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<serde_json::Value, AgentError>> {
        (self.run)(input, ctx.clone())
    }

    fn effect(&self) -> ToolEffect {
        self.effect
    }

    fn labels(&self) -> &[String] {
        &self.labels
    }

    fn interruptible(&self) -> bool {
        self.interruptible
    }

    fn uses_workspace(&self) -> bool {
        self.workspace
    }

    fn reversibility(&self) -> Reversibility {
        self.declared.reversibility
    }

    fn idempotent(&self) -> bool {
        self.declared.idempotent
    }

    fn retriable(&self) -> bool {
        self.declared.retriable
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn a_context_tool_sees_its_idempotency_key() {
        let tool =
            FnTool::with_context(
                "key",
                "Echo the key.",
                json!({}),
                |_input, ctx| async move {
                    Ok(json!(format!("{}/{}", ctx.run_id.as_str(), ctx.call_id)))
                },
            )
            .effect(ToolEffect::ReadOnly);
        let ctx = ToolContext::new(RunId::new("r"), "c");
        assert_eq!(tool.execute(json!({}), &ctx).await.unwrap(), json!("r/c"));
        assert_eq!(Tool::effect(&tool), ToolEffect::ReadOnly);
        assert_eq!(tool.definition().name, "key");
        assert!(format!("{tool:?}").contains("ReadOnly"));
    }

    /// A tool that implements only the required methods.
    #[derive(Debug)]
    struct Bare;

    impl Tool for Bare {
        fn name(&self) -> &'static str {
            "bare"
        }

        fn description(&self) -> &'static str {
            "Declare nothing."
        }

        fn input_schema(&self) -> serde_json::Value {
            json!({})
        }

        fn execute<'a>(
            &'a self,
            _input: serde_json::Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<serde_json::Value, AgentError>> {
            Box::pin(async { Ok(json!(null)) })
        }
    }

    /// A tool that declares the two plain flags it is given.
    #[derive(Debug)]
    struct Flags {
        idempotent: bool,
        retriable: bool,
    }

    impl Tool for Flags {
        fn name(&self) -> &'static str {
            "flags"
        }

        fn description(&self) -> &'static str {
            "Declare two flags."
        }

        fn input_schema(&self) -> serde_json::Value {
            json!({})
        }

        fn execute<'a>(
            &'a self,
            _input: serde_json::Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<serde_json::Value, AgentError>> {
            Box::pin(async { Ok(json!(null)) })
        }

        fn idempotent(&self) -> bool {
            self.idempotent
        }

        fn retriable(&self) -> bool {
            self.retriable
        }
    }

    fn echo() -> FnTool {
        FnTool::new("echo", "Echo the input.", json!({}), |input| async move {
            Ok(input)
        })
    }

    #[test]
    fn a_tool_that_declares_nothing_reads_as_irreversible() {
        let tool = Bare;
        assert_eq!(tool.reversibility(), Reversibility::Irreversible);
        assert!(!tool.idempotent());
        assert!(!tool.retriable());
        assert_eq!(tool.confinement(), None);
        assert_eq!(tool.builtin(), None);
        assert!(!declared_retriable(&tool));

        let shared: Arc<dyn Tool> = echo().shared();
        assert_eq!(shared.reversibility(), Reversibility::Irreversible);
        assert!(!shared.idempotent());
        assert!(!shared.retriable());
        assert_eq!(shared.confinement(), None);
        assert_eq!(shared.builtin(), None);
        assert!(!declared_retriable(shared.as_ref()));
    }

    #[test]
    fn retriable_without_idempotent_reads_as_not_retriable() {
        let cases = [
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (true, true, true),
        ];
        for (idempotent, retriable, expected) in cases {
            let tool = Flags {
                idempotent,
                retriable,
            };
            assert_eq!(
                declared_retriable(&tool),
                expected,
                "idempotent {idempotent}, retriable {retriable}"
            );
        }

        let unkeyed: Arc<dyn Tool> = echo().retriable().shared();
        assert!(unkeyed.retriable());
        assert!(!declared_retriable(unkeyed.as_ref()));
    }

    #[test]
    fn a_fn_tool_forwards_its_plain_flags() {
        let tool: Arc<dyn Tool> = echo()
            .reversibility(Reversibility::Clean)
            .idempotent()
            .retriable()
            .shared();
        assert_eq!(tool.reversibility(), Reversibility::Clean);
        assert!(tool.idempotent());
        assert!(tool.retriable());
        assert!(declared_retriable(tool.as_ref()));
        assert_eq!(tool.confinement(), None);
        assert_eq!(tool.builtin(), None);
    }

    #[test]
    fn effects_order_from_least_to_most_impact() {
        assert!(ToolEffect::ReadOnly < ToolEffect::Internal);
        assert!(ToolEffect::Internal < ToolEffect::Write);
        assert!(ToolEffect::Write < ToolEffect::External);
        for effect in ToolEffect::ALL {
            let wire = serde_json::to_value(effect).unwrap();
            assert_eq!(wire, serde_json::json!(effect.as_str()));
        }
    }

    #[test]
    fn a_new_context_has_no_deadline_and_a_live_token() {
        let ctx = ToolContext::new(RunId::new("r"), "c");
        assert_eq!((ctx.run_id.as_str(), ctx.call_id.as_str()), ("r", "c"));
        assert_eq!((ctx.session_id.clone(), ctx.step), (None, 0));
        assert!(ctx.workspace.is_none());
        assert!(!ctx.cancel.is_cancelled());
        assert_eq!(ctx.time_left(), None);
        assert_eq!((ctx.principal, ctx.authorization_waits), (None, 0));
    }

    #[test]
    fn the_time_left_counts_down_to_zero() {
        let ahead = ToolContext {
            deadline: Some(Instant::now() + Duration::from_secs(30)),
            ..ToolContext::new(RunId::new("r"), "c")
        };
        let left = ahead.time_left().expect("a deadline");
        assert!(
            left <= Duration::from_secs(30) && left > Duration::from_secs(20),
            "{left:?}"
        );
        let past = ToolContext {
            deadline: Instant::now().checked_sub(Duration::from_secs(1)),
            ..ToolContext::new(RunId::new("r"), "c")
        };
        assert_eq!(past.time_left(), Some(Duration::ZERO));
    }
}
