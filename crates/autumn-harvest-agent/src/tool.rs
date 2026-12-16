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
use crate::reversibility::conformance::FenceCase;
use crate::reversibility::kernel::KeyPurpose;
use crate::reversibility::{
    Builtin, Classified, CompensationStatus, Confined, Executed, Fence, KeyPlacement, Precondition,
    Reconciled, RemoteCopy, Reversibility, TargetRef, UndoToken, effect_key,
};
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
/// Do not join the three with a separator: a child run id holds a colon,
/// so two calls can join to one text. Use
/// [`effect_key`](Self::effect_key) and
/// [`compensation_key`](Self::compensation_key) instead (issue #3035).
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
    /// tool that runs for long stops on it, as the sandbox tool does. It
    /// also fires when the call runs out of its time budget (issue #3018).
    /// The harness then waits a short grace and drops the call.
    pub cancel: CancellationToken,
    /// The time by which the call must end, if its attempt has a deadline
    /// (issue #2913).
    ///
    /// A tool call gets the deadline of the attempt less
    /// [`SAVE_RESERVE`](crate::harness::SAVE_RESERVE), or sooner by the
    /// tool time budget (issue #3018). A reconcile keeps the smaller report
    /// reserve of five seconds instead. An attempt shorter than four
    /// reserves keeps a quarter of the time left as its reserve. A tool can
    /// refuse work that cannot finish before it. Read it with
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
    /// The run of this call under its idempotency key, from 1 (issue #3014).
    ///
    /// It is 1 on the first run. A run after a crash, a reclaim or a redrive
    /// has 2 or more. So a tool can see that an earlier run may have acted.
    /// A reconcile gets the attempt after the one with the unknown outcome.
    ///
    /// The tool-call activity sets it to the earlier starts of its activity
    /// plus 1 (issue #3020). Only a tool whose repeat is safe runs with 2 or
    /// more, unless the app sets `AgentHarness::rerun_in_doubt`.
    pub attempt: u32,
    /// The name of the approval signal that released this call, if a person
    /// approved it (issue #3014).
    ///
    /// It is `None` when no approval released the call. A tool can record it
    /// beside its effect, to name the approval that allowed the effect.
    ///
    /// The harness sets it only for a run that opts in to reversibility
    /// with a mode other than `Off` (issue #3021). Any other run keeps the
    /// request bytes of an older release, so its tool reads `None`.
    pub approval: Option<String>,
    /// The predicate that the write of this call must hold, atomically
    /// (issue #3035).
    ///
    /// Only the `agent_tool_effect` activity sets it, from the recorded
    /// [`Classified::precondition`] of a tool with
    /// [`Tool::captures`]. The tool echoes the precondition that it applied
    /// in [`Executed::precondition_echo`].
    pub precondition: Option<Precondition>,
    /// The latest `valid_until` and `Remote` expiry that the harness
    /// accepts for this call (#3033).
    ///
    /// It is set only for a tool with [`Tool::captures`] or
    /// [`Tool::compensates`], in a run whose mode is not `Off`, with a
    /// non-zero undo window. Any other call reads `None`.
    pub undo_deadline: Option<autumn_harvest::jiff::Timestamp>,
    /// The digest of the manifest entry that the decision applied to an
    /// imported MCP tool (issue #3061).
    ///
    /// Only the `agent_tool_effect` activity sets it, from the recorded
    /// [`ToolCallRequest::entry_digest`](crate::ToolCallRequest::entry_digest).
    /// A reconcile of the call keeps it, because it can run the call again.
    /// The adapter of an imported tool refuses the send when its live entry
    /// has another digest. Any other call reads `None`.
    pub entry_digest: Option<String>,
}

impl ToolContext {
    /// A context for `call_id` of `run_id` at step 0.
    ///
    /// It has no session, no workspace, no deadline, no principal and no
    /// approval. Its attempt is 1. Its token never fires unless the caller
    /// cancels it.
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
            attempt: 1,
            approval: None,
            precondition: None,
            undo_deadline: None,
            entry_digest: None,
        }
    }

    /// The forward key of this call (issue #3035).
    ///
    /// It reads only the run id, the step and the call id. So it stays the
    /// same across every re-run of the call, unlike the engine key of the
    /// activity. Send it as the `Idempotency-Key` of the write, or use it
    /// as the name of an object that the call creates.
    #[must_use]
    pub fn effect_key(&self) -> String {
        effect_key(
            KeyPurpose::Forward,
            self.run_id.as_str(),
            self.step,
            &self.call_id,
        )
    }

    /// The key of the fencing write of a reconcile of this call (issue
    /// #3042).
    ///
    /// A reconcile that finds nothing applies a fence before it returns
    /// `NotLanded`: a bump under `If-Match v0`, or a tombstone at the key
    /// name under `If-Absent`. Send this key as the `Idempotency-Key` of
    /// that write. It never equals the forward key or the undo key.
    #[must_use]
    pub fn fence_key(&self) -> String {
        effect_key(
            KeyPurpose::Fence,
            self.run_id.as_str(),
            self.step,
            &self.call_id,
        )
    }

    /// The key of the compensation of this call (issue #3035).
    ///
    /// It never equals the forward key of any call. In
    /// [`Tool::compensate`] the context names the forward call, so this is
    /// the key of the inverse write.
    #[must_use]
    pub fn compensation_key(&self) -> String {
        effect_key(
            KeyPurpose::Undo,
            self.run_id.as_str(),
            self.step,
            &self.call_id,
        )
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

    /// Whether [`reconcile`](Self::reconcile) can find out whether a call
    /// landed (issue #3014). The default is [`idempotent`](Self::idempotent),
    /// because the default reconcile runs the call again under its key.
    ///
    /// Override it together with `reconcile`. A tool with a lookup by key
    /// can return `true` without being idempotent.
    fn reconciles(&self) -> bool {
        self.idempotent()
    }

    /// Find out whether a call with an unknown outcome landed (issue #3014).
    ///
    /// The harness calls it after a call ended with an unknown outcome: a
    /// timeout, a refused re-run or a tool error. It calls it only when
    /// [`reconciles`](Self::reconciles) is true, and only in a run under
    /// `Enforce` that passed the phase 2 patch. `ctx` holds the idempotency
    /// key of that call, and the next [`attempt`](ToolContext::attempt).
    /// `capture` is the recorded capture of the call, or `None` for a call
    /// with no capture (issue #3042).
    ///
    /// A compensable call, with a capture or an undo intent, goes through
    /// the `IfPresent` rule. Name the pre-call state of a `NotLanded` with
    /// [`Reconciled::with_absence`], and apply its fence under
    /// [`ToolContext::fence_key`]. Name the proof of a `Landed` with
    /// [`Reconciled::with_presence`]. Declare
    /// [`key_placement`](Self::key_placement) first.
    ///
    /// The default checks [`idempotent`](Self::idempotent), not
    /// `reconciles`. An idempotent tool runs the call again under the same
    /// key. Its output gives [`Reconciled::landed`], and its error passes
    /// through. Any other tool gives [`Reconciled::Unknowable`]. A failed
    /// run proves nothing, so the default never gives `NotLanded`.
    ///
    /// Return [`Reconciled::not_landed`] only when a strongly consistent
    /// lookup by the key found nothing, and the reconcile itself applied a
    /// fence. Without the fence, a delayed forward request can land after
    /// the lookup. A search or a dedupe of the target is no fence, so return
    /// [`Reconciled::unknowable`] for it.
    fn reconcile<'a>(
        &'a self,
        input: serde_json::Value,
        capture: Option<&'a Classified>,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Reconciled, AgentError>> {
        // The default reads only the key, never the capture.
        let _ = capture;
        if !self.idempotent() {
            return Box::pin(async {
                Ok(Reconciled::unknowable(
                    "the tool is not idempotent and has no lookup by key",
                ))
            });
        }
        let run = self.execute(input, ctx);
        Box::pin(async move { run.await.map(Reconciled::landed) })
    }

    /// Where a call of this tool puts its effect key, so that
    /// [`reconcile`](Self::reconcile) can find the call by key (issue
    /// #3042). The default is `None`.
    ///
    /// The harness reads it for a compensable call only: a call with a
    /// capture or an undo intent. With no placement, or with eventually
    /// consistent metadata, such a call never reconciles to `NotLanded`. A
    /// token of its `Landed` compensates only with a strong placement and a
    /// [`Presence`](crate::reversibility::Presence) proof by key. Declare
    /// only what the target enforces.
    fn key_placement(&self) -> Option<KeyPlacement> {
        None
    }

    /// Whether the tool can take back its own effect with
    /// [`compensate`](Self::compensate) (issue #3035). The default is
    /// `false`.
    ///
    /// Declare `true` only when `execute_effect` returns an undo token and
    /// `compensate` consumes it. A declared class below `Irreversible`
    /// counts only when the harness holds the undo or this is true.
    fn compensates(&self) -> bool {
        false
    }

    /// Whether the harness reads the class of a call with
    /// [`classify`](Self::classify) before the call runs (issue #3035). The
    /// default is `false`.
    ///
    /// The `agent_tool_capture` activity then records the capture after the
    /// approval gate and before the dispatch. Only such a tool gets a
    /// [`ToolContext::precondition`].
    fn captures(&self) -> bool {
        false
    }

    /// Read the class of one call at execution time, before it runs (issue
    /// #3035).
    ///
    /// The harness calls it only when [`captures`](Self::captures) is
    /// true. The capture can carry a before-image, a precondition and the
    /// fence of the target. The harness accepts a class at most the bound
    /// of the call.
    ///
    /// The default returns the static bound
    /// [`reversibility`](Self::reversibility) with the basis `Declared`, no
    /// precondition, no before-image, no fence and an empty target.
    fn classify<'a>(
        &'a self,
        input: serde_json::Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Classified, AgentError>> {
        let _ = (input, ctx);
        let class = self.reversibility();
        Box::pin(async move { Ok(Classified::new(class, TargetRef::default())) })
    }

    /// Run the tool and return its result with an undo token (issue
    /// #3035).
    ///
    /// The `agent_tool_effect` activity calls it for a request with a
    /// precondition, a class or an undo intent. Apply
    /// [`ToolContext::precondition`] atomically, and echo it in
    /// [`Executed::precondition_echo`]. Build the token with
    /// [`ToolContext::effect_key`] as its key.
    ///
    /// The default runs [`execute`](Self::execute) and returns no token
    /// and no echo.
    fn execute_effect<'a>(
        &'a self,
        input: serde_json::Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        let run = self.execute(input, ctx);
        Box::pin(async move { run.await.map(Executed::new) })
    }

    /// Take back the effect of one call with its undo `token` (issue
    /// #3035).
    ///
    /// The harness calls it only for a token that it checked. `ctx` names
    /// the forward call and its recorded principal.
    /// [`ToolContext::compensation_key`] is the key of the inverse write.
    /// Return a status, never tool text. A restore over a concurrent write
    /// returns `Conflict` and overwrites nothing.
    ///
    /// The default returns [`CompensationStatus::Unsupported`].
    fn compensate<'a>(
        &'a self,
        token: &'a UndoToken,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        let _ = (token, ctx);
        Box::pin(async { Ok(CompensationStatus::Unsupported) })
    }

    /// Whether the tool may keep a `Remote` before-image (issue #3047). The
    /// default is `false`.
    ///
    /// Declare `true` only when two things hold. The target deletes each
    /// copy at its `expires_at` by itself, because no Harvest run is sure to
    /// be alive then. And
    /// [`discard_before_image`](Self::discard_before_image) deletes a copy
    /// now. A capture with a `Remote` before-image of any other tool is
    /// `Residue` at most.
    fn discards_before_image(&self) -> bool {
        false
    }

    /// Delete the remote copy `copy` of a before-image now (issue #3047).
    ///
    /// The harness calls it on a compensation that settles the token. It
    /// also calls it on the erasure of the source run, and for a copy that
    /// no record keeps. `ctx` names the forward call and its recorded
    /// principal. A copy that is already gone is a success, so a repeat
    /// changes nothing.
    ///
    /// The default refuses, so a tool that declares
    /// [`discards_before_image`](Self::discards_before_image) must
    /// implement it.
    fn discard_before_image<'a>(
        &'a self,
        copy: &'a RemoteCopy,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let _ = (copy, ctx);
        let err = AgentError::new(
            crate::error::ErrorKind::Refused,
            "the tool cannot discard a remote before-image",
        );
        Box::pin(std::future::ready(Err(err)))
    }

    /// The remote fence that the captures of this tool claim (issue #3040).
    /// The default is [`Fence::None`].
    ///
    /// Declare `VersionCas` or `KeyedCreate` only for a target that
    /// enforces the predicate of the fence atomically. The capture accepts
    /// only this fence, so a capture that claims another fence records no
    /// fence. Give a [`fence_case`](Self::fence_case) too. The startup lint
    /// lists a tool with a remote fence and no case.
    fn fence(&self) -> Fence {
        Fence::None
    }

    /// The concurrent-write case of the declared [`fence`](Self::fence)
    /// (issue #3040). The default is `None`.
    ///
    /// The case builds this tool over a target that another writer can
    /// change during each call.
    /// [`conformance::check`](crate::reversibility::conformance::check)
    /// runs it in a test of the app. The echo of a precondition catches
    /// wiring drift only, so only this case proves the atomic check.
    fn fence_case(&self) -> Option<FenceCase> {
        None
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
    use crate::reversibility::{Classified, Reconciled};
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

    #[tokio::test]
    async fn default_reconcile_is_unknowable_for_a_tool_that_is_not_idempotent() {
        let runs = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let seen = Arc::clone(&runs);
        let tool = FnTool::new("send", "Send once.", json!({}), move |_input| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async { Ok(json!("sent")) }
        });
        let ctx = ToolContext::new(RunId::new("r"), "c");
        assert!(!tool.reconciles());
        let reconciled = tool.reconcile(json!({}), None, &ctx).await.unwrap();
        assert!(
            matches!(reconciled, Reconciled::Unknowable { .. }),
            "{reconciled:?}"
        );
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 0);

        let bare = Bare.reconcile(json!({}), None, &ctx).await.unwrap();
        assert!(matches!(bare, Reconciled::Unknowable { .. }), "{bare:?}");
        assert!(!Bare.reconciles());
    }

    #[tokio::test]
    async fn an_idempotent_fn_tool_reconciles_to_landed_under_the_same_key() {
        let tool: Arc<dyn Tool> = FnTool::with_context(
            "put",
            "Put once per key.",
            json!({}),
            |input, ctx| async move {
                Ok(json!({
                    "key": format!("{}:{}:{}", ctx.run_id.as_str(), ctx.step, ctx.call_id),
                    "attempt": ctx.attempt,
                    "input": input,
                }))
            },
        )
        .idempotent()
        .shared();
        assert!(tool.reconciles());
        let ctx = ToolContext {
            step: 4,
            attempt: 2,
            ..ToolContext::new(RunId::new("r"), "c")
        };
        let forward = tool.execute(json!({"n": 1}), &ctx).await.unwrap();
        let reconciled = tool.reconcile(json!({"n": 1}), None, &ctx).await.unwrap();
        assert_eq!(reconciled, Reconciled::landed(forward.clone()));
        let Reconciled::Landed { output, undo, .. } = reconciled else {
            panic!("a landed result");
        };
        assert_eq!(output["key"], json!("r:4:c"));
        assert_eq!(output, forward);
        assert_eq!(undo, None);
    }

    #[tokio::test]
    async fn the_default_reconcile_passes_an_error_through_and_never_says_not_landed() {
        let tool = FnTool::new("put", "Fail.", json!({}), |_input| async {
            Err(AgentError::refused("bad input"))
        })
        .idempotent();
        let ctx = ToolContext::new(RunId::new("r"), "c");
        let err = tool.reconcile(json!({}), None, &ctx).await.unwrap_err();
        assert_eq!(err.kind(), crate::error::ErrorKind::Refused);
        let err = FnTool::new("put", "Fail.", json!({}), |_input| async {
            Err(AgentError::new(crate::error::ErrorKind::Tool, "down"))
        })
        .idempotent()
        .reconcile(json!({}), None, &ctx)
        .await
        .unwrap_err();
        assert_eq!(err.kind(), crate::error::ErrorKind::Tool);
    }

    #[test]
    fn a_tool_may_reconcile_without_being_idempotent() {
        /// A tool with a lookup by key that is not idempotent.
        #[derive(Debug)]
        struct Lookup;

        impl Tool for Lookup {
            fn name(&self) -> &'static str {
                "lookup"
            }

            fn description(&self) -> &'static str {
                "Look up a key."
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

            fn reconciles(&self) -> bool {
                true
            }

            fn reconcile<'a>(
                &'a self,
                _input: serde_json::Value,
                _capture: Option<&'a Classified>,
                _ctx: &'a ToolContext,
            ) -> BoxFuture<'a, Result<Reconciled, AgentError>> {
                Box::pin(async { Ok(Reconciled::not_landed()) })
            }
        }

        assert!(Lookup.reconciles());
        assert!(!Lookup.idempotent());
        let ctx = ToolContext::new(RunId::new("r"), "c");
        let reconciled = futures::executor::block_on(Lookup.reconcile(json!({}), None, &ctx));
        assert_eq!(reconciled.unwrap(), Reconciled::not_landed());
    }

    /// Issue #3035. A tool that declares nothing keeps working: each phase 3
    /// method has a safe default. `execute_effect` runs `execute` and
    /// returns no token, and `compensate` gives `Unsupported`, also for a
    /// token of an unknown version.
    #[tokio::test]
    async fn the_phase_3_methods_default_to_no_undo() {
        use crate::reversibility::{CompensationStatus, Executed, Fence, TargetRef, UndoToken};

        assert!(!Bare.compensates());
        assert!(!Bare.captures());
        let ctx = ToolContext::new(RunId::new("r"), "c");
        let classified = Bare.classify(json!({}), &ctx).await.unwrap();
        assert_eq!(classified.class(), Reversibility::Irreversible);
        assert_eq!(classified.basis(), &crate::reversibility::Basis::Declared);
        assert_eq!(
            (
                classified.precondition(),
                classified.before(),
                classified.fence()
            ),
            (None, None, Fence::None)
        );
        assert_eq!(classified.target(), &TargetRef::default());

        let declared = echo().reversibility(Reversibility::Residue);
        let classified = declared.classify(json!({}), &ctx).await.unwrap();
        assert_eq!(classified.class(), Reversibility::Residue);

        let executed = echo().execute_effect(json!({"a": 1}), &ctx).await.unwrap();
        assert_eq!(executed, Executed::new(json!({"a": 1})));
        let err = FnTool::new("fail", "Fail.", json!({}), |_input| async {
            Err(AgentError::refused("no"))
        })
        .execute_effect(json!({}), &ctx)
        .await
        .unwrap_err();
        assert_eq!(err.kind(), crate::error::ErrorKind::Refused);

        let later: UndoToken = serde_json::from_value(json!({"v": 7, "key": "k"})).unwrap();
        assert!(!later.is_supported());
        for token in [
            later,
            UndoToken::new(
                ctx.effect_key(),
                TargetRef::default(),
                crate::reversibility::Inverse::Discard,
            ),
        ] {
            let status = Bare.compensate(&token, &ctx).await.unwrap();
            assert_eq!(status, CompensationStatus::Unsupported);
        }
    }

    /// Issue #3035. The keys read only the run, the step and the call id,
    /// so a re-run of the call reads the same keys. The forward key never
    /// equals the compensation key.
    #[test]
    fn the_keys_of_a_call_are_stable_across_re_runs() {
        use crate::reversibility::{EFFECT_KEY_LEN, FORWARD_KEY_PREFIX, UNDO_KEY_PREFIX};

        let first = ToolContext {
            step: 3,
            ..ToolContext::new(RunId::new("root:d1"), "toolu_1")
        };
        let rerun = ToolContext {
            attempt: 2,
            authorization_waits: 1,
            approval: Some("tool_approval:3:0:toolu_1".to_owned()),
            ..first.clone()
        };
        assert_eq!(first.effect_key(), rerun.effect_key());
        assert_eq!(first.compensation_key(), rerun.compensation_key());
        assert_ne!(first.effect_key(), first.compensation_key());
        assert!(first.effect_key().starts_with(FORWARD_KEY_PREFIX));
        assert!(first.compensation_key().starts_with(UNDO_KEY_PREFIX));
        assert_eq!(first.effect_key().len(), EFFECT_KEY_LEN);

        let shifted = ToolContext {
            step: 1,
            ..ToolContext::new(RunId::new("root"), "d1:3:toolu_1")
        };
        assert_ne!(first.effect_key(), shifted.effect_key());
        let other_step = ToolContext {
            step: 4,
            ..first.clone()
        };
        assert_ne!(first.effect_key(), other_step.effect_key());
        assert_eq!((first.precondition, first.undo_deadline), (None, None));
    }

    #[test]
    fn a_new_context_is_the_first_attempt_with_no_approval() {
        let ctx = ToolContext::new(RunId::new("r"), "c");
        assert_eq!((ctx.attempt, ctx.approval), (1, None));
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
