//! The conformance kit of the remote fences (issue #3040).
//!
//! The echo of a precondition catches wiring drift only. Nothing in the
//! harness can prove that a target enforces the predicate of a fence
//! atomically. This kit proves it for one tool, in a test of the app.
//!
//! A tool that declares `VersionCas` or `KeyedCreate` with
//! [`Tool::fence`] gives a [`FenceCase`] with [`Tool::fence_case`]. The
//! case builds the tool over a [`FenceTarget`]: a target that another
//! writer can change during each call. [`check`] then runs each
//! [`Scenario`] through the capture, effect and compensate paths of the
//! harness. A concurrent write lands before or inside each write of the
//! tool, and the kit reads the target after it:
//!
//! - a forward after a concurrent write fails and writes nothing (R24);
//! - an undo after a concurrent write gives `Conflict` and keeps the bytes
//!   of the other writer (R25);
//! - a write that checks the version and then writes in a second step
//!   loses the race inside the call. The kit then reads the bytes of the
//!   tool in place of the bytes of the other writer;
//! - after an undo, the same forward runs again and fails (V18).
//!
//! A fixture that skips the atomic check fails one of these scenarios. The
//! startup lint lists a tool with a remote fence and no case. Section 5.4
//! and section 9 of `docs/design/DESIGN-2972-3-compensation.md` hold the
//! rules.
//!
//! The kit proves only what the target of the case does. A case over a
//! test double proves the tool against the double. So the double must model
//! the guarded write of the real target, and its race must land inside
//! that write.

use std::any::{Any, TypeId};
use std::fmt;
use std::sync::Arc;

use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::capture::{CaptureRequest, Captured};
use super::kernel::{KeyPurpose, remote_fence};
use super::key::effect_key;
use super::undo::{CompensationStatus, Fence, UndoIntent, UndoToken};
use super::wire::{OutcomeKind, RevCall, RevMode};
use super::{BASE_VOCAB, Reversibility};
use crate::authorization::Principal;
use crate::error::{AgentError, ErrorKind};
use crate::harness::AgentHarness;
use crate::message::ToolCall;
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::tool::Tool;
use crate::types::{ToolCallRequest, ToolOutcome};

/// The run id of each call of the kit.
const RUN: &str = "conformance-run";

/// The step of each call of the kit.
const STEP: u32 = 0;

/// The call id of each call of the kit.
const CALL: &str = "conformance-call";

/// The end user of each call of the kit.
const END_USER: &str = "conformance-user";

/// One call of a case, as the target of the case sees it (issue #3040).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CaseCall {
    /// The input of the forward call.
    pub input: Value,
    /// The forward effect key of the call. A `KeyedCreate` target names
    /// its object from it.
    pub forward_key: String,
}

/// A target that another writer can change during each call of a case
/// (issue #3040).
///
/// Each method acts on the target that the forward of `call` writes. An
/// observation is any text that changes with each write to that target,
/// its absence included. Two observations with no write between them are
/// equal.
pub trait FenceTarget: Send + Sync {
    /// Read the target of `call` now.
    fn observe<'a>(&'a self, call: &'a CaseCall) -> BoxFuture<'a, Result<String, AgentError>>;

    /// Another writer writes the target of `call` now, with no guard. The
    /// write moves the version, and for a `KeyedCreate` target it creates
    /// or edits the object at the name. Returns the observation after it.
    fn interfere<'a>(&'a self, call: &'a CaseCall) -> BoxFuture<'a, Result<String, AgentError>>;

    /// Arm one write of another writer. It lands when the next write of
    /// the tool reaches the target of `call`, before the target checks the
    /// guard of that write. A read never fires it.
    fn arm_race<'a>(&'a self, call: &'a CaseCall) -> BoxFuture<'a, Result<(), AgentError>>;

    /// The observation right after the armed write landed, or `None` when
    /// it has not fired.
    fn raced<'a>(&'a self, call: &'a CaseCall)
    -> BoxFuture<'a, Result<Option<String>, AgentError>>;
}

/// One fresh tool over one fresh target, with the input of its forward
/// (issue #3040).
#[derive(Clone)]
pub struct CaseRig {
    tool: Arc<dyn Tool>,
    target: Arc<dyn FenceTarget>,
    input: Value,
}

impl CaseRig {
    /// A rig of `tool` over `target`. The forward of each scenario calls
    /// the tool with `input`.
    #[must_use]
    pub fn new(tool: Arc<dyn Tool>, target: Arc<dyn FenceTarget>, input: Value) -> Self {
        Self {
            tool,
            target,
            input,
        }
    }
}

impl fmt::Debug for CaseRig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CaseRig")
            .field("tool", &self.tool.name())
            .field("input", &self.input)
            .finish_non_exhaustive()
    }
}

/// The concurrent-write case of a tool with a remote fence (issue #3040).
///
/// It holds a function that builds a fresh [`CaseRig`]. The kit builds one
/// rig for each scenario, so no scenario sees the writes of another.
#[derive(Debug, Clone, Copy)]
pub struct FenceCase {
    rig: fn() -> CaseRig,
}

impl FenceCase {
    /// A case whose rigs `rig` builds.
    #[must_use]
    pub const fn new(rig: fn() -> CaseRig) -> Self {
        Self { rig }
    }

    /// A fresh rig of the case.
    #[must_use]
    pub fn rig(&self) -> CaseRig {
        (self.rig)()
    }
}

/// One scenario of the kit (issue #3040).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Scenario {
    /// The capture, a concurrent write, then the forward. The forward
    /// fails and writes nothing (R24).
    WriteBeforeForward,
    /// A concurrent write lands inside the forward, before its write
    /// reaches the target. The forward fails and writes nothing.
    RaceInForward,
    /// The forward, a concurrent write, then the undo. The undo gives
    /// `Conflict` and writes nothing (R25).
    WriteBeforeUndo,
    /// A concurrent write lands inside the undo, before its write reaches
    /// the target. The undo gives `Conflict` and writes nothing.
    RaceInUndo,
    /// The forward, then the undo, which gives `Restored`. The same
    /// forward then runs again, fails and writes nothing (V18).
    LateForwardAfterUndo,
}

/// Each scenario, in the order that [`check`] runs them.
pub const SCENARIOS: [Scenario; 5] = [
    Scenario::WriteBeforeForward,
    Scenario::RaceInForward,
    Scenario::WriteBeforeUndo,
    Scenario::RaceInUndo,
    Scenario::LateForwardAfterUndo,
];

impl Scenario {
    /// The stable name of the scenario, such as `race_in_forward`.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::WriteBeforeForward => "write_before_forward",
            Self::RaceInForward => "race_in_forward",
            Self::WriteBeforeUndo => "write_before_undo",
            Self::RaceInUndo => "race_in_undo",
            Self::LateForwardAfterUndo => "late_forward_after_undo",
        }
    }
}

impl fmt::Display for Scenario {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

/// Why a scenario failed (issue #3040).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Failure {
    /// The harness refused the capture with a fixed code.
    CaptureRefused {
        /// The code of the refusal.
        code: String,
    },
    /// The recorded capture holds another fence than the declared one. A
    /// fence counts only with its precondition on the forward.
    CaptureFence {
        /// The fence that the harness recorded.
        recorded: Fence,
    },
    /// A forward with no concurrent write failed.
    ForwardFailed {
        /// The text of the outcome.
        content: String,
    },
    /// A forward over a concurrent write did not fail.
    ForwardLanded,
    /// The outcome of a forward that must land kept no undo token.
    NoToken,
    /// The token of the forward holds another fence than the declared one.
    TokenFence {
        /// The fence of the token.
        token: Fence,
    },
    /// The undo gave another status than the scenario needs.
    Status {
        /// The status that the undo gave.
        got: CompensationStatus,
        /// The status that the scenario needs.
        want: CompensationStatus,
    },
    /// The armed write never fired, so the tool wrote nothing to the
    /// target, or the target missed the write.
    RaceNotFired,
    /// The target changed after the write of the other writer. The tool
    /// wrote over it.
    Overwritten,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CaptureRefused { code } => write!(f, "the harness refused the capture: {code}"),
            Self::CaptureFence { recorded } => {
                write!(f, "the recorded capture holds the fence {recorded:?}")
            }
            Self::ForwardFailed { content } => write!(f, "the forward failed: {content}"),
            Self::ForwardLanded => f.write_str("the forward landed over a concurrent write"),
            Self::NoToken => f.write_str("the forward kept no undo token"),
            Self::TokenFence { token } => write!(f, "the token holds the fence {token:?}"),
            Self::Status { got, want } => write!(f, "the undo gave {got:?}, not {want:?}"),
            Self::RaceNotFired => f.write_str("the armed write never fired"),
            Self::Overwritten => f.write_str("the tool wrote over the concurrent write"),
        }
    }
}

/// Why [`check`] refused a tool (issue #3040).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ConformanceError {
    /// The tool declares no remote fence, so the kit has nothing to prove.
    #[error("the tool {tool} declares no remote fence")]
    NoFence {
        /// The name of the tool.
        tool: String,
    },
    /// The tool declares a remote fence but gives no case.
    #[error("the tool {tool} declares a remote fence but gives no fence case")]
    NoCase {
        /// The name of the tool.
        tool: String,
    },
    /// The case builds a tool of another type, name or fence.
    #[error("the fence case of the tool {tool} builds another tool")]
    RigMismatch {
        /// The name of the tool.
        tool: String,
    },
    /// The target of the case failed.
    #[error("{scenario}: the target failed: {message}")]
    Target {
        /// The scenario that ran.
        scenario: Scenario,
        /// The error of the target.
        message: String,
    },
    /// The harness failed an activity.
    #[error("{scenario}: the harness failed: {message}")]
    Harness {
        /// The scenario that ran.
        scenario: Scenario,
        /// The error payload of the activity.
        message: String,
    },
    /// The tool broke the rule of a scenario.
    #[error("{scenario}: {failure}")]
    Failed {
        /// The scenario that failed.
        scenario: Scenario,
        /// Why it failed.
        failure: Failure,
    },
}

/// The proof that a tool passed each scenario (issue #3040).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Conformed {
    /// The name of the tool.
    pub tool: String,
    /// The fence that the tool declares.
    pub fence: Fence,
    /// Each scenario that passed, in order.
    pub scenarios: Vec<Scenario>,
}

/// Run each [`Scenario`] of the fence case of `tool` (issue #3040).
///
/// # Errors
///
/// Refuses a tool with no remote fence, a tool with no case and a case that
/// builds another tool. Returns the first scenario that fails, with its
/// [`Failure`].
pub async fn check(tool: &dyn Tool) -> Result<Conformed, ConformanceError> {
    let name = tool.name().to_owned();
    let fence = tool.fence();
    if !remote_fence(fence) {
        return Err(ConformanceError::NoFence { tool: name });
    }
    let Some(case) = tool.fence_case() else {
        return Err(ConformanceError::NoCase { tool: name });
    };
    let declared = type_of(tool);
    for scenario in SCENARIOS {
        let rig = case.rig();
        if type_of(rig.tool.as_ref()) != declared
            || rig.tool.name() != name
            || rig.tool.fence() != fence
        {
            return Err(ConformanceError::RigMismatch { tool: name });
        }
        Run::new(scenario, fence, rig).go().await?;
    }
    Ok(Conformed {
        tool: name,
        fence,
        scenarios: SCENARIOS.to_vec(),
    })
}

/// Run [`check`] for each tool of `tools` that declares a remote fence
/// (issue #3040).
///
/// # Errors
///
/// Returns the first error of [`check`]. A fenced tool with no case is an
/// error.
pub async fn check_each(tools: &[Arc<dyn Tool>]) -> Result<Vec<Conformed>, ConformanceError> {
    let mut passed = Vec::new();
    for tool in tools {
        if remote_fence(tool.fence()) {
            passed.push(check(tool.as_ref()).await?);
        }
    }
    Ok(passed)
}

/// The concrete type of `tool`.
fn type_of(tool: &dyn Tool) -> TypeId {
    let any: &dyn Any = tool;
    any.type_id()
}

/// A model that the kit never calls.
#[derive(Debug)]
struct NoModel;

impl AgentModel for NoModel {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let err = AgentError::new(ErrorKind::Config, "the conformance kit calls no model");
        Box::pin(std::future::ready(Err(err)))
    }
}

/// One scenario over one fresh rig.
struct Run {
    scenario: Scenario,
    fence: Fence,
    harness: AgentHarness,
    target: Arc<dyn FenceTarget>,
    call: CaseCall,
    request: ToolCallRequest,
}

impl Run {
    fn new(scenario: Scenario, fence: Fence, rig: CaseRig) -> Self {
        let CaseRig {
            tool,
            target,
            input,
        } = rig;
        let request = forward_request(tool.as_ref(), &input);
        let call = CaseCall {
            input,
            forward_key: effect_key(KeyPurpose::Forward, RUN, STEP, CALL),
        };
        let harness = AgentHarness::new(Arc::new(NoModel)).tool(tool);
        Self {
            scenario,
            fence,
            harness,
            target,
            call,
            request,
        }
    }

    async fn go(mut self) -> Result<(), ConformanceError> {
        self.capture().await?;
        match self.scenario {
            Scenario::WriteBeforeForward => {
                let after = self.interfere().await?;
                self.forward_fails(&after).await
            }
            Scenario::RaceInForward => {
                self.arm_race().await?;
                let outcome = self.effect().await?;
                let raced = self.raced_now().await?;
                if !no_effect(&outcome) {
                    return Err(self.failed(Failure::ForwardLanded));
                }
                self.unchanged(&raced).await
            }
            Scenario::WriteBeforeUndo => {
                let token = self.forward().await?;
                let after = self.interfere().await?;
                self.undo(&token, &CompensationStatus::Conflict).await?;
                self.unchanged(&after).await
            }
            Scenario::RaceInUndo => {
                let token = self.forward().await?;
                self.arm_race().await?;
                self.undo(&token, &CompensationStatus::Conflict).await?;
                let raced = self.raced_now().await?;
                self.unchanged(&raced).await
            }
            Scenario::LateForwardAfterUndo => {
                let token = self.forward().await?;
                self.undo(&token, &CompensationStatus::Restored).await?;
                let after = self.observe().await?;
                self.forward_fails(&after).await
            }
        }
    }

    const fn failed(&self, failure: Failure) -> ConformanceError {
        ConformanceError::Failed {
            scenario: self.scenario,
            failure,
        }
    }

    fn target_error(&self, err: &AgentError) -> ConformanceError {
        ConformanceError::Target {
            scenario: self.scenario,
            message: err.to_string(),
        }
    }

    const fn harness_error(&self, message: String) -> ConformanceError {
        ConformanceError::Harness {
            scenario: self.scenario,
            message,
        }
    }

    /// Capture the call and bind its precondition to the forward, as the
    /// workflow does.
    async fn capture(&mut self) -> Result<(), ConformanceError> {
        let captured = self
            .harness
            .tool_capture(
                CaptureRequest::new(self.request.clone()),
                CancellationToken::new(),
                None,
            )
            .await
            .map_err(|message| self.harness_error(message))?;
        let classified = match captured {
            Captured::Classified { classified } => classified,
            Captured::Refused { code } => {
                return Err(self.failed(Failure::CaptureRefused { code }));
            }
            Captured::Unknown => {
                let code = "unknown".to_owned();
                return Err(self.failed(Failure::CaptureRefused { code }));
            }
        };
        if classified.fence() != self.fence {
            let recorded = classified.fence();
            return Err(self.failed(Failure::CaptureFence { recorded }));
        }
        self.request.precondition = classified.precondition().cloned();
        self.request.undo_intent = Some(UndoIntent::Token);
        Ok(())
    }

    async fn effect(&self) -> Result<ToolOutcome, ConformanceError> {
        self.harness
            .tool_effect_with_starts(self.request.clone(), CancellationToken::new(), None, 0)
            .await
            .map_err(|message| self.harness_error(message))
    }

    /// Run the forward, which must land with a token of the declared
    /// fence.
    async fn forward(&self) -> Result<UndoToken, ConformanceError> {
        let outcome = self.effect().await?;
        if outcome.is_error {
            let content = outcome.content;
            return Err(self.failed(Failure::ForwardFailed { content }));
        }
        let Some(token) = outcome.undo else {
            return Err(self.failed(Failure::NoToken));
        };
        if token.fence() != self.fence {
            let token = token.fence();
            return Err(self.failed(Failure::TokenFence { token }));
        }
        Ok(*token)
    }

    /// Run the forward, which must fail and leave the target at `after`.
    async fn forward_fails(&self, after: &str) -> Result<(), ConformanceError> {
        let outcome = self.effect().await?;
        if !no_effect(&outcome) {
            return Err(self.failed(Failure::ForwardLanded));
        }
        self.unchanged(after).await
    }

    async fn undo(
        &self,
        token: &UndoToken,
        want: &CompensationStatus,
    ) -> Result<(), ConformanceError> {
        let compensated = self
            .harness
            .compensate_call_with_starts(&self.request, token, CancellationToken::new(), None, 0)
            .await
            .map_err(|message| self.harness_error(message))?;
        if &compensated.status != want {
            return Err(self.failed(Failure::Status {
                got: compensated.status,
                want: want.clone(),
            }));
        }
        Ok(())
    }

    async fn observe(&self) -> Result<String, ConformanceError> {
        self.target
            .observe(&self.call)
            .await
            .map_err(|err| self.target_error(&err))
    }

    async fn interfere(&self) -> Result<String, ConformanceError> {
        self.target
            .interfere(&self.call)
            .await
            .map_err(|err| self.target_error(&err))
    }

    async fn arm_race(&self) -> Result<(), ConformanceError> {
        self.target
            .arm_race(&self.call)
            .await
            .map_err(|err| self.target_error(&err))
    }

    async fn raced(&self) -> Result<Option<String>, ConformanceError> {
        self.target
            .raced(&self.call)
            .await
            .map_err(|err| self.target_error(&err))
    }

    /// The observation after the armed write, which must have fired.
    async fn raced_now(&self) -> Result<String, ConformanceError> {
        self.raced()
            .await?
            .ok_or_else(|| self.failed(Failure::RaceNotFired))
    }

    /// Fail when the target moved away from `expected`.
    async fn unchanged(&self, expected: &str) -> Result<(), ConformanceError> {
        if self.observe().await? == expected {
            Ok(())
        } else {
            Err(self.failed(Failure::Overwritten))
        }
    }
}

/// Whether an outcome took no effect: an error that kept no token and
/// does not say that the call landed.
const fn no_effect(outcome: &ToolOutcome) -> bool {
    outcome.is_error
        && outcome.undo.is_none()
        && !matches!(
            outcome.kind,
            Some(OutcomeKind::Effect | OutcomeKind::Unknown)
        )
}

/// The opted-in forward request of a call of `tool` with `input`.
fn forward_request(tool: &dyn Tool, input: &Value) -> ToolCallRequest {
    ToolCallRequest {
        run_id: RUN.to_owned(),
        session_id: None,
        step: STEP,
        call: ToolCall {
            id: CALL.to_owned(),
            name: tool.name().to_owned(),
            arguments: input.clone(),
        },
        memory_scope: None,
        read_only: false,
        allowed_tools: None,
        labels: None,
        flow_labels: std::collections::BTreeSet::new(),
        workspace: None,
        skill: None,
        allowed_effects: None,
        probe_effects: None,
        principal: Some(Principal::end_user(END_USER)),
        authorization_waits: 0,
        rev: Some(RevCall {
            bound: Reversibility::Irreversible,
            scope: tool.effect(),
            retriable: false,
            speculative: false,
            mode: RevMode::Shadow,
            vocab: BASE_VOCAB,
        }),
        approval: None,
        precondition: None,
        undo_intent: None,
        entry_digest: None,
    }
}
