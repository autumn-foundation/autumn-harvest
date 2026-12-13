//! The post-terminal undo of a run tree (issue #3048).
//!
//! [`agent_compensation`] is the one serializer of the compensations of a
//! tree (O18). Its business id is `agent_compensation:<root>`, and the
//! post-terminal route starts it through signal-with-start with
//! `AllowDuplicate`. So a second request attaches to the run that is in
//! flight, and a request after the close starts a fresh run.
//!
//! One run takes these steps:
//!
//! 1. It drains each [`UNDO_REQUEST_TREE`] signal and queues the calls that
//!    the requests name.
//! 2. The activity [`agent_compensation_admit`] reads the tree through the
//!    sealed undo source. It folds the statuses of each earlier run of the
//!    tree. It refuses a root that admits no undo. It gives one pass for
//!    each run that a request names (V21).
//! 3. Each pass runs newest first through `agent_tool_compensate`, and
//!    stops at the first status that is not a success (V22). A token that
//!    an earlier run settled keeps its status and runs nothing (V20).
//! 4. An unfenced `NotLanded` keeps the remote copies of its token, as a
//!    live undo does (issue #3042). After the passes of an admission the
//!    run waits one durable timer and reads each such target again. The
//!    readback compensates a late landing, or the run escalates it.
//! 5. With no request left, the run waits on the signal behind a durable
//!    timer to the latest bound that it admitted. At that close it records
//!    `Expired` for each admitted call that no status settled. The activity
//!    [`agent_compensation_close`] deletes their remote copies, and the run
//!    completes.
//! 6. After [`COMPENSATIONS_PER_RUN`] compensations the run continues as
//!    new. A pass that the cap cuts goes back to the queue by its named
//!    call. The input carries the fold, the open calls and the queue.
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. Input, history and output hold refs, statuses and timestamps
//! only. The token and the forward call stay in the source run.

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use autumn_harvest::error::HarvestError;
use autumn_harvest::jiff::Timestamp;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use tokio_util::sync::CancellationToken;

use crate::authorization::{self, AskStep, DEFAULT_AUTHORIZATION_TIMEOUT_SECS, ResumeStep};
use crate::reversibility::compensation::{Fold, canonical, requested};
use crate::reversibility::kernel::{self, Pass, pass_runs, pass_step};
use crate::reversibility::registry::READBACK_SECS;
use crate::reversibility::{
    Admission, AdmitPass, AdmitRequest, COMPENSATION_ATTR, COMPENSATIONS_PER_RUN, CallRef,
    CloseRequest, Closed, CompensateRequest, Compensated, CompensationInput, CompensationReport,
    CompensationStatus, MAX_ADMIT_CALLS, MAX_QUEUED_CALLS, Settled, UNDO_REQUEST_TREE, UndoPark,
    undo_authorization_name,
};
use crate::workflow::{agent_tool_compensate_info, await_answer, harness};

/// The id prefix of the timer before a readback (issue #3042). The id ends
/// with the round of the readback in this run.
const READBACK_TIMER: &str = "agent.compensation.readback";

/// A token whose `NotLanded` waits for a readback (issue #3042).
struct Due {
    /// The call of the token.
    call: CallRef,
    /// The bound of the token, from its admission.
    valid_until: Option<Timestamp>,
}

/// The state of one run of [`agent_compensation`]. Each field is rebuilt
/// from history on replay, and the continue-as-new input carries it.
struct TreeRun {
    /// The root execution of the tree.
    root: String,
    /// The fold of every recorded status.
    fold: Fold,
    /// The admitted calls that no status settled, in admission order.
    open: Vec<CallRef>,
    /// The named calls that no admission read yet.
    queued: VecDeque<CallRef>,
    /// The latest bound of an admitted token.
    close_by: Option<Timestamp>,
    /// The activity clock of the last admission.
    clock: Option<Timestamp>,
    /// The compensate activities of this run.
    compensations: u32,
    /// The named calls that a person asked to undo (issue #3050). Their
    /// compensation may wait for the user to connect an account.
    attended: BTreeSet<CallRef>,
    /// The tokens whose readback is due, in the order of their status.
    due: Vec<Due>,
    /// The status of each readback of this run.
    read_back: Vec<Settled>,
    /// The readback rounds of this run. Each round has its own timer id.
    rounds: u32,
}

impl TreeRun {
    /// The run that `input` starts.
    fn new(input: CompensationInput) -> Self {
        let mut fold = Fold::default();
        for settled in input.settled {
            fold.record(&settled.call, settled.status);
        }
        // Each ref keys on its canonical form, as the fold does (V20).
        let mut open: Vec<CallRef> = Vec::new();
        for call in input.open {
            let call = canonical(call);
            if !open.contains(&call) {
                open.push(call);
            }
        }
        let mut attended = BTreeSet::new();
        for call in input.attended {
            attended.insert(canonical(call));
        }
        let mut queued = Vec::new();
        for call in input.queued {
            queued.push(canonical(call));
        }
        let mut run = Self {
            root: input.root,
            fold,
            open,
            queued: VecDeque::new(),
            close_by: input.close_by,
            clock: input.clock,
            compensations: 0,
            attended,
            due: Vec::new(),
            read_back: Vec::new(),
            rounds: 0,
        };
        run.queue(queued);
        run
    }

    /// Take the requests `payloads`: queue their calls, and mark each call
    /// that a person asked for (issue #3050). A full queue takes no call,
    /// so the marks stay within the bound of the queue.
    fn take(&mut self, payloads: Vec<serde_json::Value>) {
        let (calls, attended) = requested(payloads);
        self.queue(calls);
        for call in attended {
            if self.queued.contains(&call) {
                self.attended.insert(call);
            }
        }
    }

    /// Queue each call of `calls` that the queue does not hold yet. A full
    /// queue takes no call (lesson d), and a later request can name it
    /// again.
    fn queue(&mut self, calls: Vec<CallRef>) {
        for call in calls {
            if self.queued.contains(&call) {
                continue;
            }
            if self.queued.len() >= MAX_QUEUED_CALLS {
                tracing::warn!(root = %self.root, "the undo queue of the tree is full");
                return;
            }
            self.queued.push_back(call);
        }
    }

    /// Put `calls` back at the front of the queue, in their order.
    fn requeue(&mut self, calls: Vec<CallRef>) {
        for call in calls.into_iter().rev() {
            self.queued.retain(|queued| *queued != call);
            self.queued.push_front(call);
        }
    }

    /// The next calls of the queue, at most [`MAX_ADMIT_CALLS`].
    fn batch(&mut self) -> Vec<CallRef> {
        let take = self.queued.len().min(MAX_ADMIT_CALLS);
        self.queued.drain(..take).collect()
    }

    /// Record `status` of `call`, and drop the call from the open list once
    /// the status settles it.
    fn record(&mut self, call: &CallRef, status: CompensationStatus) {
        self.fold.record(call, status);
        if self.fold.settled(call).is_some() {
            self.open.retain(|open| open != call);
        }
    }

    /// Admit `call` with the bound `valid_until`. The close moves to the
    /// latest bound.
    fn admit(&mut self, call: &CallRef, valid_until: Option<Timestamp>) {
        if !self.open.contains(call) {
            self.open.push(call.clone());
        }
        if let Some(until) = valid_until {
            self.close_by = Some(self.close_by.map_or(until, |seen| seen.max(until)));
        }
    }

    /// Take the requests `late` that arrived during the close. Returns
    /// whether the run goes on, because one of them queued a call.
    fn reopens(&mut self, late: Vec<serde_json::Value>) -> bool {
        self.take(late);
        !self.queued.is_empty()
    }

    /// The wait to the close, from the clock of the last admission. `None`
    /// when the run admitted no token, so it can end now.
    ///
    /// A run whose admitted tokens all settled still waits. A request that
    /// arrives before the close then attaches to it, so one serializer
    /// holds the tree for the whole window.
    fn wait(&self) -> Option<Duration> {
        let close_by = self.close_by?;
        let clock = self.clock?;
        let left = close_by.duration_since(clock).as_secs().max(0);
        // A timer counts whole seconds. One more second keeps the close
        // after the bound of each admitted token.
        Some(Duration::from_secs(
            u64::try_from(left).unwrap_or(0).saturating_add(1),
        ))
    }

    /// The input that carries this run into its next run.
    fn carry(&self) -> CompensationInput {
        let mut input = CompensationInput::new(self.root.clone());
        input.settled = self.fold.statuses();
        input.open.clone_from(&self.open);
        input.queued = self.queued.iter().cloned().collect();
        input.close_by = self.close_by;
        input.clock = self.clock;
        input.attended = self.attended.iter().cloned().collect();
        input
    }

    /// The report of the run.
    fn report(&self) -> CompensationReport {
        CompensationReport {
            root: self.root.clone(),
            statuses: self.fold.statuses(),
            compensations: self.compensations,
            readbacks: self.read_back.clone(),
        }
    }
}

/// The post-terminal undo of one run tree (issue #3048).
///
/// See the [module docs](self). The run never retries an `InDoubt`. A
/// compensate that fails or times out for good records `InDoubt`, and the
/// admission of any later run reads it the same way. So no token
/// compensates twice.
///
/// # Errors
///
/// Returns the error of an admission that failed for good, or of an
/// engine command.
#[workflow]
pub async fn agent_compensation(
    ctx: &WorkflowContext,
    input: CompensationInput,
) -> Result<CompensationReport, String> {
    let mut run = TreeRun::new(input);
    let drained = ctx
        .drain_signals_raw(UNDO_REQUEST_TREE)
        .map_err(|err| err.to_string())?;
    run.take(drained);
    // An operator lists the runs of one tree by this attribute. The upsert
    // appends no event. It follows the first drain. A signal that waits at
    // the cursor makes the cycle read as a replay, and a replay drops the
    // upsert.
    let attr = serde_json::Value::String(run.root.clone());
    if let Err(err) = ctx.upsert_search_attrs([(COMPENSATION_ATTR.to_owned(), Some(attr))]) {
        tracing::warn!(error = %err, "the compensation search attribute was not set");
    }
    loop {
        let drained = ctx
            .drain_signals_raw(UNDO_REQUEST_TREE)
            .map_err(|err| err.to_string())?;
        run.take(drained);
        if run.queued.is_empty() {
            let Some(wait) = run.wait() else {
                return Ok(run.report());
            };
            let next = ctx
                .wait_for_signal_timeout(UNDO_REQUEST_TREE, wait)
                .await
                .map_err(|err| err.to_string())?;
            let Some(payload) = next else {
                close(ctx, &mut run).await?;
                // The run stays open while the close runs, so a request can
                // attach to it then. The run reads it before it ends.
                let late = ctx
                    .drain_signals_raw(UNDO_REQUEST_TREE)
                    .map_err(|err| err.to_string())?;
                if run.reopens(late) {
                    continue;
                }
                return Ok(run.report());
            };
            run.take(vec![payload]);
            // A request that queues nothing admits nothing, so no admission
            // moves the clock. The run reads the clock here, so the next
            // wait still ends at the close.
            if run.queued.is_empty() {
                run.clock = Some(ctx.system_now());
            }
            continue;
        }
        let request = AdmitRequest::new(run.root.clone(), run.batch());
        let admission: Admission = ctx
            .execute_activity(&agent_compensation_admit_info(), request)
            .await
            .map_err(|err| err.to_string())?;
        run.clock = Some(admission.now);
        for settled in admission.earlier {
            run.record(&settled.call, settled.status);
        }
        for settled in admission.refused {
            run.record(&settled.call, settled.status);
        }
        let mut passes = admission.passes.into_iter();
        let mut again = Vec::new();
        for pass in passes.by_ref() {
            match compensate_pass(ctx, &mut run, pass).await? {
                Ended::Done => {}
                Ended::Again(named) => again.push(named),
                Ended::Capped(named) => {
                    again.push(named);
                    break;
                }
            }
        }
        // A pass that did not end goes back to the front of the queue by
        // its named call. The cap or the result cap cut it. Each pass after
        // a cap cut goes back too. The next admission reads each suffix
        // again, and a settled token keeps its status (V20).
        again.extend(passes.map(|pass| pass.named));
        run.requeue(again);
        // Each readback runs before the run reads its next request, before
        // a continue-as-new and before the close. So no input carries one.
        readbacks(ctx, &mut run).await?;
        if run.compensations >= COMPENSATIONS_PER_RUN {
            let carried = serde_json::to_value(run.carry()).map_err(|err| err.to_string())?;
            ctx.continue_as_new(carried)
                .await
                .map_err(|err| err.to_string())?;
            return Ok(run.report());
        }
    }
}

/// How one pass ended.
enum Ended {
    /// The pass ended: each step ran, or a status stopped it.
    Done,
    /// Each step of a pass that the result cap cut was a success. The run
    /// queues the named call again for the rest.
    Again(CallRef),
    /// The cap of [`COMPENSATIONS_PER_RUN`] cut the pass. The run queues
    /// the named call again for its next run.
    Capped(CallRef),
}

/// Run one pass, newest first (V22). It stops at the first status that is
/// not a success, and the older steps stay open.
///
/// The pass also stops before a compensate that would pass the cap of
/// [`COMPENSATIONS_PER_RUN`].
async fn compensate_pass(
    ctx: &WorkflowContext,
    run: &mut TreeRun,
    admitted: AdmitPass,
) -> Result<Ended, String> {
    let mut pass = Pass::Running;
    let attended = run.attended.contains(&admitted.named);
    for step in admitted.steps {
        if !pass_runs(pass) {
            break;
        }
        let runs = run.fold.settled(&step.call).is_none() && step.status.is_none();
        if runs && run.compensations >= COMPENSATIONS_PER_RUN {
            return Ok(Ended::Capped(admitted.named));
        }
        let status = if let Some(settled) = run.fold.settled(&step.call) {
            // A token that a status settled never compensates again (V20).
            settled.clone()
        } else if let Some(status) = step.status {
            run.record(&step.call, status.clone());
            status
        } else {
            run.admit(&step.call, step.valid_until);
            let ended = compensate(ctx, &run.root, &step.call, attended).await?;
            run.compensations = run.compensations.saturating_add(ended.activities);
            run.record(&step.call, ended.status.clone());
            if ended.readback {
                run.due.push(Due {
                    call: step.call.clone(),
                    valid_until: step.valid_until,
                });
            }
            ended.status
        };
        pass = pass_step(pass, status.kernel());
    }
    // A cut pass that stopped at a status stays stopped. Only one whose
    // steps were each a success goes on, so a status that leaves its token
    // open never loops.
    if admitted.cut && pass_runs(pass) {
        Ok(Ended::Again(admitted.named))
    } else {
        // A named call that no request queues again needs no mark. So the
        // marks stay within the bound of the queue (issue #3050).
        if !run.queued.contains(&admitted.named) {
            run.attended.remove(&admitted.named);
        }
        Ok(Ended::Done)
    }
}

/// The end of the compensation of one token.
struct TokenRun {
    /// The status of the last compensate.
    status: CompensationStatus,
    /// The compensate activities that ran.
    activities: u32,
    /// The harness kept the remote copies for a readback (issue #3042).
    readback: bool,
}

/// Run one `agent_tool_compensate` for `call` and read its status. Returns
/// the status, the number of compensate activities that ran and whether a
/// readback is due.
///
/// Each request sets `readback_follows`, as the live undo does (issue
/// #3042). The harness then keeps the remote copies of an unfenced
/// `NotLanded`, and the result says so. The run reads that target again in
/// [`readbacks`].
///
/// The inverse runs under the recorded principal of the forward call. When
/// it raises `authorization_required` and a person asked for the undo
/// (`attended`), the run parks on [`undo_authorization_name`] of the call
/// (issue #3050). The harness sends the notice to the end user of the
/// forward call, so this history holds no request and no end user.
/// `Connected` runs the inverse again on a new activity. The tool asks
/// before it acts, so the re-run never runs an inverse twice (V13). The
/// kernel bounds the waits.
///
/// An unattended undo records `NeedsAuthorization`, and so does any other
/// end of a wait. That status leaves the token open, so a later request
/// can compensate it.
///
/// A compensate that failed or timed out for good records `InDoubt`. Its
/// inverse may have landed, so the run never schedules it again. A later
/// run reads the same history as `InDoubt` too.
///
/// # Errors
///
/// Returns an engine error that is not a failed activity, such as a cancel.
async fn compensate(
    ctx: &WorkflowContext,
    root: &str,
    call: &CallRef,
    attended: bool,
) -> Result<TokenRun, String> {
    let mut wait = 0;
    let mut activities: u32 = 0;
    loop {
        let parks = authorization::ask_step(wait, attended) == AskStep::Wait;
        let park = parks.then(|| UndoPark::new(wait, DEFAULT_AUTHORIZATION_TIMEOUT_SECS));
        let request = CompensateRequest::new(root, call.clone())
            .with_park(park)
            .with_readback_follows(true);
        let in_doubt = Compensated::new(CompensationStatus::InDoubt);
        let ended = match ctx
            .execute_activity::<_, serde_json::Value>(&agent_tool_compensate_info(), request)
            .await
        {
            Ok(result) => serde_json::from_value::<Compensated>(result).unwrap_or(in_doubt),
            // A failed or timed-out compensate may have run its inverse. It
            // reads `InDoubt`, so the run records it and never runs it
            // again (V20).
            Err(
                HarvestError::ActivityFailed { .. }
                | HarvestError::Timeout { .. }
                | HarvestError::PayloadTooLarge { .. }
                | HarvestError::PayloadTooDeep { .. },
            ) => in_doubt,
            Err(other) => return Err(other.to_string()),
        };
        activities = activities.saturating_add(1);
        if !(ended.parked && parks) {
            return Ok(TokenRun {
                status: ended.status,
                activities,
                readback: ended.readback,
            });
        }
        let name = undo_authorization_name(call, wait);
        let timeout = DEFAULT_AUTHORIZATION_TIMEOUT_SECS;
        let (end, _) = await_answer(ctx, false, &name, timeout).await?;
        match authorization::resume_step(end) {
            ResumeStep::Retry => wait = wait.saturating_add(1),
            ResumeStep::Refuse => {
                return Ok(TokenRun {
                    status: CompensationStatus::NeedsAuthorization,
                    activities,
                    readback: false,
                });
            }
        }
    }
}

/// The wait before a readback at `now`, in whole seconds (issue #3042).
///
/// It is [`READBACK_SECS`], as in a live undo, while a token of `due` has
/// an open bound or no bound. One timer serves each due token. So a bound
/// that comes sooner never shortens it. A shorter wait would read the other
/// targets before a late forward lands. It also gains nothing for its own
/// token: a readback at or after the bound gives `Expired`. When each bound
/// has passed, the wait is zero, because each readback gives `Expired`.
fn readback_wait(now: Timestamp, due: &[Due]) -> u64 {
    for entry in due {
        if entry.valid_until.is_none_or(|until| until > now) {
            return READBACK_SECS;
        }
    }
    0
}

/// Run each readback that is due (issue #3042).
///
/// A `NotLanded` of a token with no remote fence proves nothing for good,
/// because a late forward can still land. The run waits one durable timer
/// of [`readback_wait`], then runs `agent_tool_compensate` again for each
/// due token. That request keeps no copy, so a status that settles the
/// token deletes them. A late landing is compensated. Any status that is
/// not a success escalates: the run logs it as a warning for a person.
///
/// The fold keeps the status that settled the token, so no pass and no
/// later run compensates it again (V20). The admission reads the readback
/// in this history too, and the fold keeps the earlier status.
///
/// # Errors
///
/// Returns the engine error of the timer or of a cancel.
async fn readbacks(ctx: &WorkflowContext, run: &mut TreeRun) -> Result<(), String> {
    let due = std::mem::take(&mut run.due);
    if due.is_empty() {
        return Ok(());
    }
    let wait = readback_wait(ctx.system_now(), &due);
    if wait > 0 {
        ctx.timer(&format!("{READBACK_TIMER}:{}", run.rounds), wait)
            .await
            .map_err(|err| err.to_string())?;
    }
    run.rounds = run.rounds.saturating_add(1);
    for entry in due {
        let request = CompensateRequest::new(run.root.clone(), entry.call.clone());
        let status = match ctx
            .execute_activity::<_, serde_json::Value>(&agent_tool_compensate_info(), request)
            .await
        {
            Ok(result) => serde_json::from_value::<Compensated>(result)
                .map_or(CompensationStatus::InDoubt, |done| done.status),
            Err(
                HarvestError::ActivityFailed { .. }
                | HarvestError::Timeout { .. }
                | HarvestError::PayloadTooLarge { .. }
                | HarvestError::PayloadTooDeep { .. },
            ) => CompensationStatus::InDoubt,
            Err(other) => return Err(other.to_string()),
        };
        run.compensations = run.compensations.saturating_add(1);
        if kernel::compensated(status.kernel()) {
            tracing::info!(call = ?entry.call, status = ?status, "a readback settled a call");
        } else {
            tracing::warn!(
                call = ?entry.call,
                status = ?status,
                "a readback needs a person: a late landing may stay"
            );
        }
        run.read_back.push(Settled::new(entry.call, status));
    }
    // The timer and the readbacks took time. The next wait reads the clock
    // here, so it still ends at the close.
    run.clock = Some(ctx.system_now());
    Ok(())
}

/// Close the run (issue #3033). Each admitted call that no status settled
/// gets `Expired`, and the close activity deletes its remote copies.
///
/// # Errors
///
/// Returns the error of an engine command, such as a cancel. A failed
/// close activity leaves each copy to its target, which deletes it at its
/// expiry.
async fn close(ctx: &WorkflowContext, run: &mut TreeRun) -> Result<(), String> {
    let calls = std::mem::take(&mut run.open);
    if calls.is_empty() {
        return Ok(());
    }
    let request = CloseRequest::new(run.root.clone(), calls.clone());
    match ctx
        .execute_activity::<_, Closed>(&agent_compensation_close_info(), request)
        .await
    {
        Ok(_) | Err(HarvestError::ActivityFailed { .. } | HarvestError::Timeout { .. }) => {}
        Err(other) => return Err(other.to_string()),
    }
    for call in &calls {
        run.record(call, CompensationStatus::Expired);
    }
    Ok(())
}

/// The admission of a post-terminal undo, as an activity (V21, issue
/// #3048).
///
/// It reads the tree through the sealed undo source of the harness, so its
/// input and its result hold refs, statuses and timestamps only. A read
/// failure is a status in the result, never an activity error.
///
/// # Errors
///
/// Returns an error when no harness is installed.
#[activity(
    start_to_close = "2m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_compensation_admit(
    ctx: &ActivityContext,
    request: AdmitRequest,
) -> Result<Admission, String> {
    let cancel = CancellationToken::new();
    let deadline = ctx
        .time_remaining()
        .and_then(|left| tokio::time::Instant::now().checked_add(left));
    harness(ctx)?
        .compensation_admit(request, cancel, deadline)
        .await
}

/// The close of a post-terminal undo, as an activity (issue #3048).
///
/// It deletes the remote copies of the before-images of the admitted calls
/// that no status settled. It never runs an inverse.
///
/// # Errors
///
/// Returns an error when no harness is installed.
#[activity(
    start_to_close = "2m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_compensation_close(
    ctx: &ActivityContext,
    request: CloseRequest,
) -> Result<Closed, String> {
    let cancel = CancellationToken::new();
    let deadline = ctx
        .time_remaining()
        .and_then(|left| tokio::time::Instant::now().checked_add(left));
    harness(ctx)?
        .compensation_close(request, cancel, deadline)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXEC: &str = "0190f5a8-0000-7000-8000-000000000001";

    /// Issue #3042. The readback waits [`READBACK_SECS`], as in a live
    /// undo, while any due token has an open bound. A token whose bound
    /// comes sooner never shortens the wait of another token. Only a list
    /// whose bounds all passed waits nothing, because each such readback
    /// gives `Expired`.
    #[test]
    fn the_readback_waits_inside_the_undo_window() {
        let now = Timestamp::from_second(1_000_000).expect("a valid time");
        let call = CallRef::new(EXEC, 2, "w2");
        let due = |secs: Option<i64>| Due {
            call: call.clone(),
            valid_until: secs
                .map(|secs| now + autumn_harvest::jiff::SignedDuration::from_secs(secs)),
        };
        assert_eq!(readback_wait(now, &[due(None)]), READBACK_SECS);
        assert_eq!(readback_wait(now, &[due(Some(7_200))]), READBACK_SECS);
        assert_eq!(readback_wait(now, &[due(Some(90))]), READBACK_SECS);
        assert_eq!(
            readback_wait(now, &[due(Some(7_200)), due(Some(10))]),
            READBACK_SECS,
            "a short bound never cuts the wait of another token"
        );
        assert_eq!(
            readback_wait(now, &[due(Some(-5)), due(Some(7_200))]),
            READBACK_SECS,
            "a passed bound never cuts the wait of another token"
        );
        assert_eq!(readback_wait(now, &[due(Some(-5)), due(Some(0))]), 0);
        assert_eq!(readback_wait(now, &[]), 0);
    }

    /// A request that arrives during the close reopens the run, so the run
    /// reads it before it ends. A late payload that names no call ends it.
    #[test]
    fn a_request_during_the_close_reopens_the_run() {
        let mut run = TreeRun::new(CompensationInput::new(EXEC));
        let request = crate::reversibility::TreeUndoRequest::new(vec![CallRef::new(EXEC, 2, "w2")]);
        let payload = serde_json::to_value(request).expect("encodes");
        assert!(!run.reopens(vec![serde_json::json!("junk")]));
        assert!(run.reopens(vec![payload]));
        assert_eq!(run.queued, [CallRef::new(EXEC, 2, "w2")]);
    }

    /// The run keys each ref of its input on the canonical form, so a
    /// second spelling never queues a call twice (V20).
    #[test]
    fn the_input_keys_each_ref_on_its_canonical_form() {
        let mut input = CompensationInput::new(EXEC);
        input.queued = vec![
            CallRef::new(EXEC.to_uppercase(), 2, "w2"),
            CallRef::new(EXEC, 2, "w2"),
        ];
        let run = TreeRun::new(input);
        assert_eq!(run.queued, [CallRef::new(EXEC, 2, "w2")]);
    }
}
