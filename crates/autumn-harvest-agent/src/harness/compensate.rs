//! The compensation of one undo token by the harness (issue #3038).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. [`AgentHarness::compensate_call_with_starts`] checks the token
//! against the recorded forward call, guards a re-run with the kernel and
//! runs the inverse once. [`AgentHarness::tool_compensate_with_starts`] is
//! the body of the `agent_tool_compensate` activity.

use tokio_util::sync::CancellationToken;

use super::{AgentHarness, RECONCILE_RESERVE, TimedOut, bounded, permits};
use crate::agent::AgentId;
use crate::authorization::{self, AskStep, AuthorizationRequest};
use crate::delivery::ParkedAuthorization;
use crate::error::ErrorKind;
use crate::flow::call_labels;
use crate::mcp_import::undo::{UndoRefusal, check_undo, failed_status, undo_failed};
use crate::mcp_import::{Bounds, imported};
use crate::message::RunId;
use crate::reversibility::kernel::{
    self, AfterFailure, KeyPurpose, TokenState, after_failure, may_compensate,
};
use crate::reversibility::{
    COMPENSATE_ATTEMPTS, COMPENSATE_FAILED_TYPE, CompensateRequest, Compensated,
    CompensationStatus, EFFECT_WIDER, ENTRY_DIGEST_CHANGED, ENTRY_UNCHECKED, KEY_MISMATCH,
    LABELS_CHANGED, NOT_OPTED_IN, Reversibility, SOURCE_UNREADABLE, TARGET_INVALID, TOOL_MISSING,
    TOOL_REFUSED, UNDO_SOURCE_MISSING, UndoToken, compensation_from_tool, effect_key,
    undo_authorization_name,
};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::ToolCallRequest;
use autumn_harvest::ExecutionId;
use autumn_harvest::failure::{ActivityFailure, IntoActivityErrorString};
use autumn_harvest::time::Timestamp;

impl AgentHarness {
    /// The body of the `agent_tool_compensate` activity (issue #3038).
    ///
    /// The request holds refs only. The source reader that
    /// [`undo_source`](Self::undo_source) installs finds the recorded
    /// forward call and its token from them (issue #3046). The harness then
    /// runs [`compensate_call_with_starts`](Self::compensate_call_with_starts).
    ///
    /// A source that gives no call returns its status, before any check and
    /// before the inverse. A read failure is such a status, never an
    /// activity error, so a retry never turns it into `InDoubt`. With no
    /// reader installed, each request gives [`UNDO_SOURCE_MISSING`]. The
    /// token then stays open, and a later request runs on a new activity.
    ///
    /// The read ends before the cancel grace and the report reserve of its
    /// attempt. A read that times out gives [`SOURCE_UNREADABLE`]. After an
    /// earlier start, a status that leaves the token open gives `InDoubt`
    /// instead. The earlier start may have run the inverse.
    ///
    /// A status that settles the token deletes the remote copies of its
    /// before-image (issue #3047). These are the copy of the capture and
    /// the copy of the token. The status stays as it is. A request whose
    /// caller runs a readback keeps them for an unfenced `NotLanded`, and
    /// the result then sets [`Compensated::readback`].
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
        let attempt = Attempt {
            cancel,
            deadline,
            earlier_starts,
        };
        self.tool_compensate_for(request, None, attempt).await
    }

    /// The body of the `agent_tool_compensate` activity of the run `caller`
    /// (issue #3050).
    ///
    /// It does what
    /// [`tool_compensate_with_starts`](Self::tool_compensate_with_starts)
    /// does. An inverse that raises `authorization_required` asks a person
    /// only when the request carries an [`UndoPark`](crate::reversibility::UndoPark) and `caller` names the
    /// run that waits. The harness then sends one notice to the end user of
    /// the recorded forward call, for the signal
    /// [`undo_authorization_name`] of the call. The result is
    /// [`Compensated::parked`]. Every other ask records `NeedsAuthorization`
    /// and leaves the token open.
    pub(crate) async fn tool_compensate_for(
        &self,
        request: CompensateRequest,
        caller: Option<Caller>,
        attempt: Attempt,
    ) -> Result<Compensated, String> {
        let Attempt {
            cancel,
            deadline,
            earlier_starts,
        } = attempt;
        let found = if let Some(source) = &self.undo_source {
            // The read keeps the cancel grace and the report reserve, so a
            // hung read still ends inside `start_to_close`.
            let budget = self.stage_budget(deadline, RECONCILE_RESERVE);
            bounded(source.find(&request), budget, &cancel.child_token())
                .await
                .unwrap_or_else(|TimedOut| {
                    tracing::warn!(root = %request.root, "the undo source read timed out");
                    Err(CompensationStatus::refused(SOURCE_UNREADABLE))
                })
        } else {
            tracing::info!(root = %request.root, "no undo source is installed; the token stays open");
            Err(CompensationStatus::refused(UNDO_SOURCE_MISSING))
        };
        let forward = match found {
            Ok(forward) => forward,
            Err(status) => return Ok(Compensated::new(source_status(status, earlier_starts))),
        };
        let waits = request.park.map_or(0, |park| park.waits);
        let attempt = Attempt {
            cancel,
            deadline,
            earlier_starts,
        };
        let answered = self
            .compensate_forward(&forward.request, &forward.token, attempt, waits)
            .await?;
        let mut compensated = match answered {
            Answered::Done(compensated) => compensated,
            Answered::Asked(asked) => {
                self.ask_person(&request, &forward.request, *asked, caller)
                    .await
            }
        };
        // A settled token never compensates again, so its remote copies
        // serve nothing more. The harness deletes them (issue #3047). A
        // failed delete keeps the status: the target deletes each copy at
        // its expiry.
        //
        // A caller that runs a readback for an unfenced `NotLanded` needs
        // the copies still. The forward may land late, and the readback
        // then restores from them (issue #3042). The readback request
        // deletes them, as does the expiry of each copy.
        let fenced = kernel::remote_fence(forward.token.fence());
        let readback =
            request.readback_follows && kernel::readback_due(compensated.status.kernel(), fenced);
        if compensated.status.settles() && !readback {
            let left = self
                .discard_copies(&forward.request, &forward.copies, deadline)
                .await;
            for reason in left {
                tracing::warn!(root = %request.root, reason = %reason, "a remote copy stays");
            }
        }
        // The caller reads the flag, so it runs the readback exactly when
        // the copies stay for it.
        compensated.readback = readback;
        Ok(compensated)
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
    ///    worker. The entry digest that the forward recorded must equal the
    ///    live digest of the tool, and an `Inverse::Mcp` must name it (issue
    ///    #3062). A mismatch gives [`ENTRY_DIGEST_CHANGED`] and demotes the
    ///    recorded pair. A stale pair is checked again first, and a pair that
    ///    stays unchecked gives [`ENTRY_UNCHECKED`], which keeps the token
    ///    open. A tool that does not compensate gives `Unsupported`. The
    ///    token of a workspace tool covers its target outside the
    ///    workspace only. A head move undoes its files (issue #3051).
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
    /// unless [`after_failure`] retries a transient failure. A failed
    /// inverse of an imported pair demotes the pair that the forward
    /// recorded. A retry counts only on its last attempt.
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
        let attempt = Attempt {
            cancel,
            deadline,
            earlier_starts,
        };
        Ok(
            match self.compensate_forward(forward, token, attempt, 0).await? {
                Answered::Done(compensated) => compensated,
                Answered::Asked(_) => Compensated::new(CompensationStatus::NeedsAuthorization),
            },
        )
    }

    /// The checks and the inverse of
    /// [`compensate_call_with_starts`](Self::compensate_call_with_starts),
    /// after `waits` earlier connect waits (issue #3050). An authorization
    /// ask returns what the tool needs, so the caller can decide who asks.
    async fn compensate_forward(
        &self,
        forward: &ToolCallRequest,
        token: &UndoToken,
        attempt: Attempt,
        waits: u32,
    ) -> Result<Answered, String> {
        let Attempt {
            cancel,
            deadline,
            earlier_starts,
        } = attempt;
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
        // A stale imported pair is checked again before its digests are
        // compared, as the forward send does (issue #3062). A re-run that the
        // guard stops reads nothing.
        if runs {
            self.recheck_imported(forward, &builtins, deadline, &cancel)
                .await;
        }
        let checked = self.checked(forward, token, &builtins);
        let tool = match checked {
            Ok(tool) => tool,
            Err(status) if runs => return Ok(Answered::status(status)),
            Err(_) => return Ok(Answered::status(CompensationStatus::InDoubt)),
        };
        if !runs {
            return Ok(Answered::status(CompensationStatus::InDoubt));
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
            authorization_waits: waits,
            entry_digest: forward.entry_digest.clone(),
            ..ToolContext::new(RunId::new(forward.run_id.clone()), forward.call.id.clone())
        };
        let answer = bounded(tool.compensate(token, &ctx), budget, &call_cancel).await;
        // A failed inverse of an imported pair demotes the pair that the
        // forward recorded (issue #3062). A native tool demotes nothing.
        let failed = || {
            undo_failed(tool, forward.entry_digest.as_deref());
        };
        let (retryable, why) = match answer {
            Ok(Ok(status)) => {
                let status = compensation_from_tool(status);
                if failed_status(&status) {
                    failed();
                }
                return Ok(Answered::status(status));
            }
            Ok(Err(err)) if err.authorization().is_some() => {
                let asked = err.authorization().cloned();
                return Ok(asked.map_or_else(
                    || Answered::status(CompensationStatus::NeedsAuthorization),
                    |asked| Answered::Asked(Box::new(asked)),
                ));
            }
            Ok(Err(err)) if err.kind() == ErrorKind::Refused => {
                // A refusal before the send reached no server, so the pair
                // did not fail (issue #3060).
                if !err.was_not_sent() {
                    failed();
                }
                return Ok(Answered::status(CompensationStatus::refused(TOOL_REFUSED)));
            }
            Ok(Err(err)) => (err.kind().is_retryable(), err.to_string()),
            Err(TimedOut) => (
                true,
                format!("the inverse did not finish within {budget:?}"),
            ),
        };
        tracing::warn!(tool = %tool.name(), reason = %why, "the inverse failed");
        let after = after_failure(retryable, idempotent);
        // A retry of an idempotent inverse can still succeed, so only its
        // last attempt counts as a failure.
        if after == AfterFailure::InDoubt || earlier_starts.saturating_add(1) >= COMPENSATE_ATTEMPTS
        {
            failed();
        }
        match after {
            AfterFailure::Retry => {
                Err(ActivityFailure::retryable(COMPENSATE_FAILED_TYPE, why).into_error_payload())
            }
            AfterFailure::InDoubt => Ok(Answered::status(CompensationStatus::InDoubt)),
        }
    }

    /// Check the pins of a stale imported pair again before an undo of a
    /// call that recorded an entry digest (issue #3062).
    ///
    /// The listing ends inside the stage budget of the attempt, with the
    /// cancel grace and the report reserve kept. A failed listing leaves
    /// the pair stale, and [`check_undo`] then refuses the undo with a code
    /// that keeps the token open.
    async fn recheck_imported(
        &self,
        forward: &ToolCallRequest,
        builtins: &[std::sync::Arc<dyn Tool>],
        deadline: Option<tokio::time::Instant>,
        cancel: &CancellationToken,
    ) {
        if forward.entry_digest.is_none() {
            return;
        }
        let name = &forward.call.name;
        let Some(adapter) = self
            .visible(builtins)
            .find(|tool| tool.name() == name)
            .and_then(imported)
        else {
            return;
        };
        if !adapter.is_stale() {
            return;
        }
        let budget = self.stage_budget(deadline, RECONCILE_RESERVE);
        let bounds = Bounds::new(
            Some(tokio::time::Instant::now() + budget),
            cancel.child_token(),
        );
        if let Err(err) = adapter.refresh(&bounds).await {
            tracing::warn!(
                tool = %name,
                error = %err,
                "the pins of an imported MCP tool could not be checked again before an undo",
            );
        }
    }

    /// The result of an inverse that asked for `asked` (issue #3050).
    ///
    /// The harness asks a person only for a request with an [`UndoPark`](crate::reversibility::UndoPark)
    /// that the kernel lets wait, from a known `caller`. The notice goes to
    /// the end user of the recorded `forward` call, never to a principal
    /// of the input. A failed notice still parks the call, as for a forward
    /// call: the app can read the open wait and answer it.
    ///
    /// Any other ask escalates. The harness logs it for a person, and the
    /// result is `NeedsAuthorization`. That status leaves the token open,
    /// so a later request can compensate it once the account is connected.
    async fn ask_person(
        &self,
        request: &CompensateRequest,
        forward: &ToolCallRequest,
        asked: AuthorizationRequest,
        caller: Option<Caller>,
    ) -> Compensated {
        let tool = &forward.call.name;
        let needs = Compensated::new(CompensationStatus::NeedsAuthorization);
        let (Some(park), Some(caller)) = (request.park, caller) else {
            tracing::warn!(tool = %tool, "a compensation needs an account and no person can answer; the token stays open");
            return needs;
        };
        if authorization::ask_step(park.waits, true) == AskStep::Refuse {
            tracing::warn!(tool = %tool, waits = park.waits, "the inverse still asks after its connect waits; the token stays open");
            return needs;
        }
        let asked = match asked.checked() {
            Ok(asked) => asked,
            Err(why) => {
                tracing::warn!(tool = %tool, reason = %why, "the authorization request of an inverse is not valid");
                return needs;
            }
        };
        let wait = ParkedAuthorization {
            run_id: RunId::new(forward.run_id.clone()),
            execution_id: caller.execution_id,
            agent_id: caller.agent_id,
            session_id: forward.session_id.clone(),
            principal: forward.principal.clone(),
            signal: undo_authorization_name(&request.call, park.waits),
            tool: tool.clone(),
            request: asked,
            timeout_secs: park.timeout_secs,
        };
        if let Err(err) = self.notify_authorization(wait).await {
            tracing::warn!(tool = %tool, error = %err, "the connect notice of an inverse was not sent");
        }
        Compensated::parked()
    }

    /// The tool that compensates `token` of `forward`, or the status of the
    /// first check that refuses it. The order is the order of
    /// [`compensate_call_with_starts`](Self::compensate_call_with_starts).
    /// A mismatch of the entry digest also demotes the recorded pair.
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
        // The entry that the forward recorded must still be the live entry,
        // and the token must name it (issue #3062). The check comes before
        // the compensate flag, so a changed entry is named as such.
        match check_undo(tool, forward.entry_digest.as_deref(), token.inverse()) {
            Ok(()) => {}
            Err(UndoRefusal::Unchecked) => {
                return Err(CompensationStatus::refused(ENTRY_UNCHECKED));
            }
            Err(UndoRefusal::Changed) => {
                return Err(CompensationStatus::refused(ENTRY_DIGEST_CHANGED));
            }
        }
        // A workspace undo is a head move, never a compensate (issue #3043).
        // So the token of a workspace tool covers its other target only,
        // for example the board of `swarm_claim` (issue #3051).
        if !tool.compensates() {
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
        // A token with no bound never compensates (V21, #3033). From its
        // bound on, the class of the call is `Irreversible` (V24, #3052).
        let now = Timestamp::now().as_microsecond();
        let until = token.valid_until().map(Timestamp::as_microsecond);
        if kernel::rev_at(Reversibility::Residue, until, now) == Reversibility::Irreversible {
            return Err(CompensationStatus::Expired);
        }
        Ok(tool)
    }
}

/// The run that runs a compensate activity, and so waits for a connect
/// answer (issue #3050). The activity reads it from its own context, never
/// from its input.
#[derive(Debug, Clone)]
pub struct Caller {
    /// The execution that waits. The app sends the answer to it.
    pub execution_id: ExecutionId,
    /// The durable agent of the execution, if any.
    pub agent_id: Option<AgentId>,
}

/// One attempt of a compensate activity: its cancel, its deadline and its
/// earlier starts.
pub struct Attempt {
    /// The cancel of the attempt.
    pub cancel: CancellationToken,
    /// The end of the attempt, if it has one.
    pub deadline: Option<tokio::time::Instant>,
    /// The earlier starts of the activity.
    pub earlier_starts: u32,
}

/// How the checks and the inverse of one compensation ended.
enum Answered {
    /// A result to record.
    Done(Compensated),
    /// The inverse asked for a connected account. The tool asks before it
    /// acts, by contract, so nothing landed.
    Asked(Box<AuthorizationRequest>),
}

impl Answered {
    /// A result with `status`.
    const fn status(status: CompensationStatus) -> Self {
        Self::Done(Compensated::new(status))
    }
}

/// The status that the activity records for a `status` of the source, on
/// the claim after `earlier_starts` earlier starts (issue #3046).
///
/// A status that leaves the token open reads `InDoubt` after an earlier
/// start. The earlier start may have read the source and run the inverse
/// before a crash. An open token would then let a later activity run the
/// inverse a second time. The reader cannot tell whether the inverse is
/// idempotent, because it did not read the token. Each other status
/// settles the token, so it stays as it is.
fn source_status(status: CompensationStatus, earlier_starts: u32) -> CompensationStatus {
    if earlier_starts > 0 && !status.settles() {
        CompensationStatus::InDoubt
    } else {
        status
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
    /// The same harness with `source` as its finder of forward calls. The
    /// public installer [`undo_source`](Self::undo_source) takes a sealed
    /// reader only (issue #3046).
    pub(crate) fn with_undo_source(
        mut self,
        source: std::sync::Arc<dyn crate::reversibility::FindForward>,
    ) -> Self {
        self.undo_source = Some(source);
        self
    }
}
