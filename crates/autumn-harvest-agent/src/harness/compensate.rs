//! The compensation of one undo token by the harness (issue #3038).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. [`AgentHarness::compensate_call_with_starts`] checks the token
//! against the recorded forward call, guards a re-run with the kernel and
//! runs the inverse once. [`AgentHarness::tool_compensate_with_starts`] is
//! the body of the `agent_tool_compensate` activity.

use tokio_util::sync::CancellationToken;

use super::{AgentHarness, RECONCILE_RESERVE, TimedOut, bounded, permits};
use crate::error::ErrorKind;
use crate::flow::call_labels;
use crate::message::RunId;
use crate::reversibility::kernel::{
    AfterFailure, KeyPurpose, TokenState, after_failure, may_compensate,
};
use crate::reversibility::{
    COMPENSATE_FAILED_TYPE, CompensateRequest, Compensated, CompensationStatus, EFFECT_WIDER,
    KEY_MISMATCH, LABELS_CHANGED, NOT_OPTED_IN, TARGET_INVALID, TOOL_MISSING, TOOL_REFUSED,
    UNDO_SOURCE_MISSING, UndoToken, compensation_from_tool, effect_key,
};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::ToolCallRequest;
use autumn_harvest::failure::{ActivityFailure, IntoActivityErrorString};
use autumn_harvest::time::Timestamp;

impl AgentHarness {
    /// The body of the `agent_tool_compensate` activity (issue #3038).
    ///
    /// The request holds refs only. The source reader of issue #3046 finds
    /// the recorded forward call and its token from them. The harness then
    /// runs [`compensate_call_with_starts`](Self::compensate_call_with_starts).
    ///
    /// A source that gives no call returns its status, before any check and
    /// before the inverse. A read failure is such a status, never an
    /// activity error, so a retry never turns it into `InDoubt`. With no
    /// reader installed, each request gives [`UNDO_SOURCE_MISSING`]. The
    /// token then stays open, and a later request runs on a new activity.
    ///
    /// # Errors
    ///
    /// The errors of
    /// [`compensate_call_with_starts`](Self::compensate_call_with_starts).
    pub async fn tool_compensate_with_starts(
        &self,
        request: CompensateRequest,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
        earlier_starts: u32,
    ) -> Result<Compensated, String> {
        let Some(source) = &self.undo_source else {
            tracing::info!(root = %request.root, "no undo source is installed; the token stays open");
            return Ok(Compensated::refused(UNDO_SOURCE_MISSING));
        };
        match source.find(&request).await {
            Ok((forward, token)) => {
                self.compensate_call_with_starts(&forward, &token, cancel, deadline, earlier_starts)
                    .await
            }
            Err(status) => Ok(Compensated::new(status)),
        }
    }

    /// Compensate `token` of the recorded `forward` call, on the claim after
    /// `earlier_starts` earlier starts of its activity (issue #3038).
    ///
    /// `forward` is the recorded request of the forward call, and `token`
    /// is the token of its recorded outcome. Only the source reader passes
    /// them, never a client. The harness checks them in this order, before
    /// the inverse:
    ///
    /// 1. A token of a version that this binary does not know gives
    ///    `Unsupported`. A target over its cap is refused.
    /// 2. A forward call with no opt-in holds no bound, so it is refused.
    /// 3. The key of the token must equal the forward key of the call,
    ///    recomputed from its run id, step and call id.
    /// 4. The tool must be in the recorded mandate and known to this
    ///    worker. A tool that does not compensate, or that uses the
    ///    workspace, gives `Unsupported`.
    /// 5. The effect of the tool must not be wider than the recorded scope
    ///    of the forward call, and must stay in its recorded effect sets.
    ///    The tool labels must not grow.
    /// 6. A token with no `valid_until`, or a past one, gives `Expired`.
    ///
    /// Each refusal after an earlier start gives `InDoubt` instead, unless
    /// the inverse is idempotent. The earlier start may have run the
    /// inverse, for example on a worker with another build.
    ///
    /// The re-run guard is [`may_compensate`]. A re-dispatch of an inverse
    /// that is not idempotent gives `InDoubt` and runs nothing. The inverse
    /// then runs [`Tool::compensate`] under the recorded principal of the
    /// forward call. The context names the forward call, so
    /// [`ToolContext::compensation_key`] is the undo key.
    ///
    /// The inverse ends before the cancel grace and the report reserve of
    /// its attempt. A refusal of the tool keeps no code of the tool, and an
    /// authorization ask gives `NeedsAuthorization`. Any other failure and
    /// a timeout may come after the inverse landed. They give `InDoubt`,
    /// unless [`after_failure`] retries a transient failure.
    ///
    /// # Errors
    ///
    /// The token can declare its inverse idempotent. A transient failure
    /// or a timeout of such an inverse returns a retryable error. The retry
    /// policy of the activity then runs it again.
    pub async fn compensate_call_with_starts(
        &self,
        forward: &ToolCallRequest,
        token: &UndoToken,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
        earlier_starts: u32,
    ) -> Result<Compensated, String> {
        let idempotent = token.idempotent_inverse();
        // The earlier start may have run the inverse. A re-run of an inverse
        // that is not idempotent then never acts, and never reports a
        // refusal as if nothing ran.
        // `rerun_in_doubt` never reaches this guard: it turns off the guard
        // of a forward call only, never the at-most-once rule of a token.
        let runs = may_compensate(TokenState::Open, earlier_starts, idempotent);
        let builtins = self.builtins_labelled(
            forward.memory_scope.as_ref(),
            std::iter::empty(),
            &forward.flow_labels,
        );
        let checked = self.checked(forward, token, &builtins);
        let tool = match checked {
            Ok(tool) => tool,
            Err(status) if runs => return Ok(Compensated::new(status)),
            Err(_) => return Ok(Compensated::new(CompensationStatus::InDoubt)),
        };
        if !runs {
            return Ok(Compensated::new(CompensationStatus::InDoubt));
        }
        // The inverse keeps the cancel grace and the report reserve of its
        // attempt, as a reconcile does. An inverse that ignores its
        // cancellation then still ends inside `start_to_close`.
        let budget = self.stage_budget(deadline, RECONCILE_RESERVE);
        let call_cancel = cancel.child_token();
        let ctx = ToolContext {
            session_id: forward.session_id.clone(),
            step: forward.step,
            cancel: call_cancel.clone(),
            deadline: deadline.map(|_| tokio::time::Instant::now() + budget),
            principal: forward.principal.clone(),
            attempt: earlier_starts.saturating_add(1),
            ..ToolContext::new(RunId::new(forward.run_id.clone()), forward.call.id.clone())
        };
        let answer = bounded(tool.compensate(token, &ctx), budget, &call_cancel).await;
        let (retryable, why) = match answer {
            Ok(Ok(status)) => return Ok(Compensated::new(compensation_from_tool(status))),
            Ok(Err(err)) if err.authorization().is_some() => {
                return Ok(Compensated::new(CompensationStatus::NeedsAuthorization));
            }
            Ok(Err(err)) if err.kind() == ErrorKind::Refused => {
                return Ok(Compensated::refused(TOOL_REFUSED));
            }
            Ok(Err(err)) => (err.kind().is_retryable(), err.to_string()),
            Err(TimedOut) => (
                true,
                format!("the inverse did not finish within {budget:?}"),
            ),
        };
        tracing::warn!(tool = %tool.name(), reason = %why, "the inverse failed");
        match after_failure(retryable, idempotent) {
            AfterFailure::Retry => {
                Err(ActivityFailure::retryable(COMPENSATE_FAILED_TYPE, why).into_error_payload())
            }
            AfterFailure::InDoubt => Ok(Compensated::new(CompensationStatus::InDoubt)),
        }
    }

    /// The tool that compensates `token` of `forward`, or the status of the
    /// first check that refuses it. The order is the order of
    /// [`compensate_call_with_starts`](Self::compensate_call_with_starts).
    fn checked<'a>(
        &'a self,
        forward: &ToolCallRequest,
        token: &UndoToken,
        builtins: &'a [std::sync::Arc<dyn Tool>],
    ) -> Result<&'a dyn Tool, CompensationStatus> {
        if !token.is_supported() {
            return Err(CompensationStatus::Unsupported);
        }
        if !token.target().is_valid() {
            return Err(CompensationStatus::refused(TARGET_INVALID));
        }
        let Some(rev) = forward.rev.as_ref() else {
            return Err(CompensationStatus::refused(NOT_OPTED_IN));
        };
        let key = effect_key(
            KeyPurpose::Forward,
            &forward.run_id,
            forward.step,
            &forward.call.id,
        );
        if token.key() != key {
            return Err(CompensationStatus::refused(KEY_MISMATCH));
        }
        let name = &forward.call.name;
        if !permits(builtins, forward.allowed_tools.as_ref(), name) {
            return Err(CompensationStatus::refused(TOOL_MISSING));
        }
        let Some(tool) = self.visible(builtins).find(|tool| tool.name() == name) else {
            return Err(CompensationStatus::refused(TOOL_MISSING));
        };
        // A workspace undo is a head move, never a compensate (issue #3043).
        if !tool.compensates() || tool.uses_workspace() {
            return Err(CompensationStatus::Unsupported);
        }
        if wider(tool.effect(), rev.scope, forward) {
            return Err(CompensationStatus::refused(EFFECT_WIDER));
        }
        if let Some(recorded) = &forward.labels
            && !call_labels(Some(tool)).is_subset(recorded)
        {
            return Err(CompensationStatus::refused(LABELS_CHANGED));
        }
        // A token with no bound never compensates (V21, #3033).
        if token
            .valid_until()
            .is_none_or(|until| until <= Timestamp::now())
        {
            return Err(CompensationStatus::Expired);
        }
        Ok(tool)
    }
}

/// Whether the effect `live` of a tool is wider than the forward call
/// allows: its recorded scope `scope`, its effect sets and its read-only
/// rule.
fn wider(live: ToolEffect, scope: ToolEffect, forward: &ToolCallRequest) -> bool {
    let outside = |effects: Option<&std::collections::BTreeSet<ToolEffect>>| {
        effects.is_some_and(|effects| !effects.contains(&live))
    };
    live > scope
        || (forward.read_only && live >= ToolEffect::Write)
        || outside(forward.allowed_effects.as_ref())
        || outside(forward.probe_effects.as_ref())
}

#[cfg(test)]
impl AgentHarness {
    /// The same harness with `source` as its finder of forward calls. Issue
    /// #3046 adds the public installer of the sealed reader.
    pub(crate) fn with_undo_source(
        mut self,
        source: std::sync::Arc<dyn crate::reversibility::FindForward>,
    ) -> Self {
        self.undo_source = Some(source);
        self
    }
}
