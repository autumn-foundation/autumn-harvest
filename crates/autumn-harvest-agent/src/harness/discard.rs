//! The delete of the remote copies of a before-image by the harness
//! (issue #3047).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. A `Remote` before-image is a copy of payload data that Harvest
//! erasure does not reach. The harness asks the tool that made it to delete
//! it with [`Tool::discard_before_image`]:
//!
//! - on a compensation that settles its token;
//! - when the capture or the effect refuses or drops the value that names
//!   the copy, because nothing would record it then;
//! - on the erasure of the source run, through the erasure hook of
//!   `postgres::Discards`.
//!
//! A copy that the target already deleted by its own expiry needs no call.
//! A failed delete never changes a recorded status. The target still
//! deletes the copy at its expiry, at most one undo window after the call.

use std::time::Duration;

#[cfg(feature = "postgres")]
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::Timestamp;
use tokio_util::sync::CancellationToken;

use super::{
    AgentHarness, EffectExtras, Expect, RECONCILE_RESERVE, Route, TimedOut, Window, bounded,
};
use crate::message::RunId;
#[cfg(feature = "postgres")]
use crate::reversibility::recorded_copies;
use crate::reversibility::{
    DISCARD_TIMEOUT, Dropped, OutcomeKind, Precondition, RemoteCopy, UndoIntent, UndoToken,
    Violation, clamp_token, token_copy, undo_deadline,
};
use crate::tool::{Tool, ToolContext};
use crate::types::{ToolCallRequest, ToolOutcome};

impl AgentHarness {
    /// The undo window of this worker (issue #3033).
    pub(crate) const fn undo_window_of(&self) -> Duration {
        self.undo_window
    }

    /// Whether an activity records a class under the lift of phase 3
    /// (issue #3052). `patched` holds when the call comes from a run that
    /// passed the phase 3 patch. A window of zero keeps the clamp, so no
    /// token gets the C role (issue #3033).
    pub(crate) const fn lifts(&self, patched: bool) -> bool {
        patched && !self.undo_window.is_zero()
    }

    /// The latest bound of a token or a copy for a call at `now` (issue
    /// #3033). A window of zero gives `None`.
    pub(crate) fn deadline_at(&self, now: Timestamp) -> Option<Timestamp> {
        undo_deadline(now, self.undo_window)
    }

    /// The undo deadline that `tool` reads on `route` (issues #3033 and
    /// #3047). Only an effect of an opted-in call, `opted_in`, of a tool
    /// that captures or compensates reads one. A plain call reads none.
    pub(super) fn effect_deadline(
        &self,
        tool: &dyn Tool,
        opted_in: bool,
        route: Route,
    ) -> Option<Timestamp> {
        (route.effect() && opted_in && (tool.captures() || tool.compensates()))
            .then(|| self.deadline_at(Timestamp::now()))
            .flatten()
    }

    /// Apply `extras` of an effect to `outcome` under the window of this
    /// worker, now (issue #3033). Returns the remote copy that the token of
    /// the tool named, so the caller can delete it when no record keeps it.
    /// A kept token must hold the effect key of `ctx`.
    pub(super) fn apply_extras(
        &self,
        extras: EffectExtras,
        outcome: &mut ToolOutcome,
        sent: Option<&Precondition>,
        intent: Option<UndoIntent>,
        tool: &dyn Tool,
        ctx: &ToolContext,
    ) -> Option<RemoteCopy> {
        let key = ctx.effect_key();
        let minted = extras.minted.clone();
        let window = Window {
            now: Timestamp::now(),
            width: self.undo_window_of(),
        };
        let expect = Expect {
            sent,
            intent,
            compensates: tool.compensates(),
            declared: tool.fence(),
            key: &key,
        };
        extras.apply(outcome, &expect, window);
        minted
    }

    /// The landed reconcile `outcome` with the kept token `undo` (issues
    /// #3011, #3033 and #3047).
    ///
    /// The token takes the bound of the window, on the clock of the
    /// reconcile. A token whose copy outlives that bound is dropped with a
    /// violation. The result cap may still drop the token, which fails
    /// closed: the call then has no undo. A copy that no kept token names is
    /// deleted, because no record would name it.
    pub(super) async fn landed(
        &self,
        mut outcome: ToolOutcome,
        undo: Option<Box<UndoToken>>,
        tool: &dyn Tool,
        ctx: &ToolContext,
        deadline: Option<tokio::time::Instant>,
    ) -> ToolOutcome {
        let minted = undo.as_deref().and_then(token_copy);
        match undo.map(|token| clamp_token(*token, Timestamp::now(), self.undo_window_of())) {
            Some(Ok(token)) => outcome.undo = Some(Box::new(token)),
            Some(Err(Dropped::LateCopy)) => outcome.violations.push(Violation::LateExpiry),
            Some(Err(Dropped::NoWindow)) | None => {}
        }
        let outcome = self.reconciled(outcome, OutcomeKind::Effect);
        if let Some(minted) = minted {
            let kept = outcome.undo.as_deref().and_then(token_copy);
            if kept.as_ref() != Some(&minted)
                && let Err(left) = self.discard_one(tool, &minted, ctx, deadline).await
            {
                tracing::warn!(tool = %tool.name(), reason = %left, "a dropped remote copy stays");
            }
        }
        outcome
    }

    /// Delete each copy of `copies` that the recorded call `forward` made
    /// (issue #3047). Returns one text for each copy that stays.
    ///
    /// The tool runs under the recorded principal of `forward`, and the
    /// context names that call. Each delete ends within
    /// [`DISCARD_TIMEOUT`], and before the cancel grace and the report
    /// reserve of `deadline`. A copy past its own expiry is skipped,
    /// because the target already deleted it.
    pub(crate) async fn discard_copies(
        &self,
        forward: &ToolCallRequest,
        copies: &[RemoteCopy],
        deadline: Option<tokio::time::Instant>,
    ) -> Vec<String> {
        if copies.is_empty() {
            return Vec::new();
        }
        let builtins = self.builtins_labelled(
            forward.memory_scope.as_ref(),
            std::iter::empty(),
            &forward.flow_labels,
        );
        let name = &forward.call.name;
        let Some(tool) = self.visible(&builtins).find(|tool| tool.name() == name) else {
            let now = Timestamp::now();
            return copies
                .iter()
                .filter(|copy| !copy.expired(now))
                .map(|copy| stays(copy, name, "this worker does not know the tool"))
                .collect();
        };
        let ctx = ToolContext {
            session_id: forward.session_id.clone(),
            step: forward.step,
            principal: forward.principal.clone(),
            ..ToolContext::new(RunId::new(forward.run_id.clone()), forward.call.id.clone())
        };
        let mut failures = Vec::new();
        for copy in copies {
            if let Err(why) = self.discard_one(tool, copy, &ctx, deadline).await {
                failures.push(stays(copy, name, &why));
            }
        }
        failures
    }

    /// Delete `copy` with `tool` in the context `base` (issue #3047).
    ///
    /// # Errors
    ///
    /// Returns a fixed reason when the copy stays.
    pub(crate) async fn discard_one(
        &self,
        tool: &dyn Tool,
        copy: &RemoteCopy,
        base: &ToolContext,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(), String> {
        if copy.expired(Timestamp::now()) {
            return Ok(());
        }
        if !tool.discards_before_image() {
            return Err("the tool does not discard a remote before-image".to_owned());
        }
        let budget = self
            .stage_budget(deadline, RECONCILE_RESERVE)
            .min(DISCARD_TIMEOUT);
        let cancel = CancellationToken::new();
        let ctx = ToolContext {
            session_id: base.session_id.clone(),
            step: base.step,
            principal: base.principal.clone(),
            cancel: cancel.clone(),
            deadline: Some(tokio::time::Instant::now() + budget),
            ..ToolContext::new(base.run_id.clone(), base.call_id.clone())
        };
        match bounded(tool.discard_before_image(copy, &ctx), budget, &cancel).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => Err(format!("the delete failed ({:?})", err.kind())),
            Err(TimedOut) => Err(format!("the delete did not finish within {budget:?}")),
        }
    }

    /// Delete each remote copy that the decoded history `events` names
    /// (issue #3047). Returns one text for each copy that stays.
    ///
    /// The erasure hook calls it before the erasure tombstones the run. A
    /// recorded activity that does not decode gives a text too, because a
    /// copy that it names may stay until it expires.
    #[cfg(feature = "postgres")]
    pub(crate) async fn discard_recorded(&self, events: &[WorkflowEvent]) -> Vec<String> {
        let (copies, unreadable) = recorded_copies(events);
        let mut failures: Vec<String> = unreadable
            .into_iter()
            .map(|why| {
                format!("{why}, so a remote before-image that it names may stay until it expires")
            })
            .collect();
        for (forward, copy) in copies {
            failures.extend(
                self.discard_copies(&forward, std::slice::from_ref(&copy), None)
                    .await,
            );
        }
        failures
    }
}

/// The failure text of `copy` of the tool `tool` that stays, for `why`. It
/// names the locator, which holds no secret, so an operator can delete the
/// copy.
fn stays(copy: &RemoteCopy, tool: &str, why: &str) -> String {
    let expiry = copy
        .expires_at
        .map_or_else(|| "no expiry".to_owned(), |at| at.to_string());
    format!(
        "the remote before-image {:?} of the tool {tool:?} was not deleted: {why}; the target deletes it at {expiry}",
        copy.locator
    )
}
