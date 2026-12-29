//! The post-terminal undo of a run tree: the run `agent_compensation`
//! (issue #3048).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. One run of [`AGENT_COMPENSATION_WORKFLOW`] serves one tree, under
//! the business id that [`compensation_workflow_id`] gives (O18). So two
//! requests for one tree attach to one serializer, and reverse order holds
//! on each target (O17).
//!
//! - The run waits on [`UNDO_REQUEST_TREE`]. Each request names calls by
//!   refs only. The admission activity reads the tree through the sealed
//!   [`UndoSource`](super::UndoSource), and the run compensates each
//!   admitted call through `agent_tool_compensate`.
//! - [`admit`] refuses a root that is still running, a root that continued
//!   as new or moved shards, and a durable agent (R27). It admits only a
//!   token whose unit stayed open to the end of its run, by
//!   [`kernel::root_undoable`] and [`kernel::token_undoable`] (V21).
//! - The source run names its open tokens in `AgentReport.open_undos`. A
//!   run with no report, such as a failed or a cancelled run, admits no
//!   token. That fails closed.
//! - An undo of a named call covers the suffix of the open tokens of its
//!   run, from the newest back to the named one. The pass runs newest first
//!   and stops at the first status that is not a success (V22).
//! - The admission folds the statuses of every earlier run of the tree, and
//!   each continue-as-new input carries the fold. So a restart never
//!   compensates a token that an earlier run settled (V20).
//! - An earlier run can end with an attempt that has no recorded result,
//!   for example after its worker died. The inverse may have landed. So the
//!   admission gives the token `InDoubt`, unless its inverse is idempotent
//!   under the undo key (V20, issue #2975).
//! - Input and history hold refs, statuses and timestamps only. The token
//!   and the forward call stay in the source run, so an erasure of the
//!   source reaches them.

use std::collections::BTreeMap;

use autumn_harvest::ExecutionId;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::compensate::{CompensateRequest, Compensated, SOURCE_UNREADABLE};
use super::kernel::{self, TokenState};
use super::registry::UNIT_COMMITTED;
use super::source::{Read, SourceRun, own_forward_call, read_source};
use super::undo::CompensationStatus;
use super::undo_signal::CallRef;
use crate::agent::AGENT_WORKFLOW_NAME;
use crate::reserved::AGENT_COMPENSATION_WORKFLOW;

/// The search attribute of a compensation run: the root execution of its
/// tree (issue #3048). An operator lists the runs of one tree by it.
pub const COMPENSATION_ATTR: &str = "agent_compensation_of";

/// The prefix of the business id of a compensation run (O18).
pub const COMPENSATION_ID_PREFIX: &str = "agent_compensation:";

/// The compensations that one run makes before it continues as new. Its
/// history then stays bounded, and the input carries the fold.
pub const COMPENSATIONS_PER_RUN: u32 = 64;

/// The most calls that one admission reads. The run queues the rest for
/// its next admission, so no named call is dropped.
pub const MAX_ADMIT_CALLS: usize = 64;

/// The most calls that a run queues (lesson d). A request beyond it names
/// no call, and a later request can name them again.
pub const MAX_QUEUED_CALLS: usize = 1024;

/// The longest call id that a request may name, in bytes (lesson d). A
/// longer one names no call.
pub const MAX_CALL_ID_BYTES: usize = 128;

/// The most bytes of the JSON of one admission (lesson a). It sits below
/// the default offload threshold of 256 KiB, as a capture does. The result
/// cap of the harness can lower it.
pub const MAX_ADMISSION_BYTES: u64 = 128 * 1024;

/// The bytes of the result cap that an admission leaves free for the
/// activity envelope.
const ADMISSION_ENVELOPE_BYTES: u64 = 64;

/// The code of a named call whose pass does not fit in the admission
/// result, not even one step of it. The token stays open.
pub const ADMISSION_TOO_LARGE: &str = "admission_too_large";

/// The code of a request whose root still runs. The token stays open, so a
/// request after the root ends can still undo it.
pub const ROOT_RUNNING: &str = "root_running";

/// The code of a request whose root is a child run (issue #3049).
///
/// Only the topmost run of a tree names it, so one compensation run exists
/// per tree. The token stays open, so a request at the true root can still
/// undo it.
pub const NOT_ROOT: &str = "not_root";

/// The code of a request whose root continued as new (R27). A later run
/// of the root may still use the target.
pub const ROOT_CONTINUED: &str = "root_continued";

/// The code of a request whose root moved shards (R27). Its copy on the
/// target shard is the live run.
pub const ROOT_MIGRATED: &str = "root_migrated";

/// The code of a request for a durable agent (R27). A durable agent takes
/// its undo through its live `tool_undo` signal only.
pub const DURABLE_AGENT: &str = "durable_agent";

/// The business id of the compensation run of the tree of `root` (O18).
#[must_use]
pub fn compensation_workflow_id(root: &str) -> String {
    format!("{COMPENSATION_ID_PREFIX}{root}")
}

/// One call that its run left with an open token in an open unit (issue
/// #3048). `AgentReport.open_undos` lists them in call order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OpenUndo {
    /// The step of the recorded request.
    pub step: u32,
    /// The id of the call.
    pub call_id: String,
}

impl OpenUndo {
    /// The call `call_id` at `step`.
    #[must_use]
    pub fn new(step: u32, call_id: impl Into<String>) -> Self {
        Self {
            step,
            call_id: call_id.into(),
        }
    }
}

/// One recorded status of a call (issue #3048).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Settled {
    /// The call.
    pub call: CallRef,
    /// Its status.
    pub status: CompensationStatus,
}

impl Settled {
    /// The status `status` of `call`.
    #[must_use]
    pub const fn new(call: CallRef, status: CompensationStatus) -> Self {
        Self { call, status }
    }

    /// The same status, with its call in the [`canonical`] form.
    fn canonical(self) -> Self {
        Self::new(canonical(self.call), self.status)
    }
}

/// The input of `agent_compensation` (issue #3048).
///
/// A fresh run takes the root only. A continue-as-new input also carries
/// the fold of the run, its open calls and its close time. It holds refs,
/// statuses and timestamps only. An unknown field fails the decode, so a
/// worker that does not know a later field compensates nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct CompensationInput {
    /// The root execution of the tree.
    pub root: String,
    /// The recorded status of each call that a status reached.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settled: Vec<Settled>,
    /// The admitted calls that no status settled yet. Each gets `Expired`
    /// at the close.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open: Vec<CallRef>,
    /// The named calls that no admission read yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued: Vec<CallRef>,
    /// The latest bound of an admitted token. The run closes then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_by: Option<Timestamp>,
    /// The activity clock of the last admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clock: Option<Timestamp>,
    /// The queued named calls that a person asked to undo (issue #3050).
    /// Only their compensation waits for the user to connect an account.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attended: Vec<CallRef>,
}

impl CompensationInput {
    /// The input of a fresh run for the tree of `root`.
    #[must_use]
    pub fn new(root: impl Into<String>) -> Self {
        Self {
            root: root.into(),
            settled: Vec::new(),
            open: Vec::new(),
            queued: Vec::new(),
            close_by: None,
            clock: None,
            attended: Vec::new(),
        }
    }
}

/// The output of `agent_compensation` (issue #3048). It holds refs and
/// statuses only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CompensationReport {
    /// The root execution of the tree.
    pub root: String,
    /// The recorded status of each call, the carried fold included.
    #[serde(default)]
    pub statuses: Vec<Settled>,
    /// The compensate activities that this run scheduled, each readback
    /// included.
    #[serde(default)]
    pub compensations: u32,
    /// The status of each readback that this run ran (issue #3042). A
    /// readback never changes the fold, so `statuses` keeps the status
    /// that settled the token. A report with no readback writes no field.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub readbacks: Vec<Settled>,
}

/// The input of the admission activity (issue #3048). It holds refs only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct AdmitRequest {
    /// The root execution of the tree.
    pub root: String,
    /// The calls that the requests name.
    pub calls: Vec<CallRef>,
}

impl AdmitRequest {
    /// The admission of `calls` in the tree of `root`.
    #[must_use]
    pub fn new(root: impl Into<String>, calls: Vec<CallRef>) -> Self {
        Self {
            root: root.into(),
            calls,
        }
    }
}

/// One step of a pass (issue #3048).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AdmitStep {
    /// The call.
    pub call: CallRef,
    /// The status to record without a compensate, such as `Expired` or the
    /// status of an earlier run. `None` admits a compensate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<CompensationStatus>,
    /// The bound of an admitted token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_until: Option<Timestamp>,
}

/// One pass of an admission: the suffix of one run, newest first (issue
/// #3048).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AdmitPass {
    /// The oldest named call of the run. Its suffix is the pass. The run
    /// queues it again when the pass does not end.
    pub named: CallRef,
    /// The steps to read, newest first. A token that an earlier status
    /// settled with a success has no step. The pass ends at a step with a
    /// status that is not a success.
    #[serde(default)]
    pub steps: Vec<AdmitStep>,
    /// `true` when the result cap cut the older steps of the pass (lesson
    /// a). A pass that then ends with each step a success goes back to the
    /// queue, and the next admission reads the rest.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cut: bool,
}

/// The answer of the admission activity (issue #3048). It holds refs,
/// statuses and timestamps only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Admission {
    /// The clock of the activity. The run waits from it to its close.
    pub now: Timestamp,
    /// The folded status of each call of this admission that a run of the
    /// tree recorded, this run included.
    #[serde(default)]
    pub earlier: Vec<Settled>,
    /// The named calls that the admission refuses on their own. No pass
    /// reads them.
    #[serde(default)]
    pub refused: Vec<Settled>,
    /// One pass for each run of the tree that a request names, in request
    /// order.
    #[serde(default)]
    pub passes: Vec<AdmitPass>,
}

/// The input of the close activity (issue #3048). It holds refs only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct CloseRequest {
    /// The root execution of the tree.
    pub root: String,
    /// The admitted calls that no status settled.
    pub calls: Vec<CallRef>,
}

impl CloseRequest {
    /// The close of `calls` in the tree of `root`.
    #[must_use]
    pub fn new(root: impl Into<String>, calls: Vec<CallRef>) -> Self {
        Self {
            root: root.into(),
            calls,
        }
    }
}

/// The answer of the close activity (issue #3048).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Closed {
    /// The remote copies that the close could not delete. Each target
    /// deletes its copy at its expiry.
    pub left: u32,
}

impl Closed {
    /// A close that left `left` copies.
    #[must_use]
    pub const fn new(left: u32) -> Self {
        Self { left }
    }
}

/// What one or more earlier runs of a tree recorded (V20).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Earlier {
    /// The recorded statuses, in history order.
    settled: Vec<Settled>,
    /// The call of each attempt with no recorded result (issue #2975).
    unfinished: Vec<CallRef>,
}

/// The status of each call that `events`, one earlier run of the tree,
/// recorded (issue #3048), and its attempts with no result (issue #2975).
///
/// The run records a status in three places: the result of each
/// `agent_tool_compensate`, the fold that its input carries, and the
/// statuses of its report. A compensate that failed or timed out for good
/// reads `InDoubt`, because its inverse may have landed. Each call is
/// keyed on its canonical form.
///
/// A scheduled compensate with no result may have run its inverse too. The
/// history does not say whether the inverse is idempotent, because the
/// token stays in the source run. So the attempt goes back on its own, and
/// [`admit_token`] decides on it.
///
/// # Errors
///
/// A payload that does not decode gives [`SOURCE_UNREADABLE`]. The fold
/// could then miss a status, so the admission fails closed.
fn earlier_statuses(events: &[WorkflowEvent]) -> Result<Earlier, CompensationStatus> {
    let unreadable = || CompensationStatus::refused(SOURCE_UNREADABLE);
    let mut found = Earlier::default();
    for (at, event) in events.iter().enumerate() {
        match event {
            WorkflowEvent::WorkflowStarted { input, .. } => {
                let input = CompensationInput::deserialize(input).map_err(|_| unreadable())?;
                let carried = input.settled.into_iter().map(Settled::canonical);
                found.settled.extend(carried);
            }
            WorkflowEvent::WorkflowCompleted { output } => {
                let report = CompensationReport::deserialize(output).map_err(|_| unreadable())?;
                let reported = report.statuses.into_iter().map(Settled::canonical);
                found.settled.extend(reported);
            }
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name,
                input,
                ..
            } if name == COMPENSATE => {
                let request = CompensateRequest::deserialize(input).map_err(|_| unreadable())?;
                let mut failed = false;
                let mut status = None;
                for later in &events[at..] {
                    match later {
                        WorkflowEvent::ActivityCompleted {
                            activity_id: id,
                            output,
                        } if id == activity_id => {
                            let done =
                                Compensated::deserialize(output).map_err(|_| unreadable())?;
                            status = Some(done.status);
                            break;
                        }
                        // The engine records the final timeout of an
                        // attempt as `ActivityTimedOut`, with no
                        // `ActivityFailed`. Its inverse may have landed too.
                        WorkflowEvent::ActivityFailed {
                            activity_id: id, ..
                        }
                        | WorkflowEvent::ActivityTimedOut {
                            activity_id: id, ..
                        } if id == activity_id => failed = true,
                        _ => {}
                    }
                }
                // A failed compensate may have run the inverse.
                let status = status.or_else(|| failed.then_some(CompensationStatus::InDoubt));
                let call = canonical(request.call);
                match status {
                    Some(status) => found.settled.push(Settled::new(call, status)),
                    None => found.unfinished.push(call),
                }
            }
            _ => {}
        }
    }
    Ok(found)
}

/// The name of the compensate activity in a history.
const COMPENSATE: &str = "agent_tool_compensate";

/// The fold of the recorded statuses of each call (V20).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Fold {
    entries: BTreeMap<CallRef, (TokenState, CompensationStatus)>,
    /// The attempts of each call with no recorded result (issue #2975).
    unfinished: BTreeMap<CallRef, u32>,
}

impl Fold {
    /// Fold one recorded `status` of `call`. A settled token stays settled,
    /// and keeps the status that settled it.
    ///
    /// The fold keys each call on its canonical form, so each spelling of
    /// one execution id reads one entry.
    pub fn record(&mut self, call: &CallRef, status: CompensationStatus) {
        let next = |state: TokenState| kernel::fold_token(state, status.kernel());
        let key = canonical(call.clone());
        match self.entries.get_mut(&key) {
            Some((TokenState::Settled, _)) => {}
            Some(entry) => *entry = (next(TokenState::Open), status),
            None => {
                self.entries.insert(key, (next(TokenState::Open), status));
            }
        }
    }

    /// Count one attempt of `call` with no recorded result (issue #2975).
    fn record_unfinished(&mut self, call: &CallRef) {
        let count = self.unfinished.entry(canonical(call.clone())).or_default();
        *count = kernel::count_attempt(*count, false);
    }

    /// The attempts of `call` with no recorded result (issue #2975).
    fn unfinished(&self, call: &CallRef) -> u32 {
        self.unfinished
            .get(&canonical(call.clone()))
            .copied()
            .unwrap_or(0)
    }

    /// The fold state of `call`. A call with no status is open.
    pub fn state(&self, call: &CallRef) -> TokenState {
        self.entries
            .get(&canonical(call.clone()))
            .map_or(TokenState::Open, |(state, _)| *state)
    }

    /// The last recorded status of `call`, if it has one.
    pub fn status(&self, call: &CallRef) -> Option<&CompensationStatus> {
        self.entries
            .get(&canonical(call.clone()))
            .map(|(_, status)| status)
    }

    /// The status that settled `call`, if one did.
    pub fn settled(&self, call: &CallRef) -> Option<&CompensationStatus> {
        match self.entries.get(&canonical(call.clone())) {
            Some((TokenState::Settled, status)) => Some(status),
            _ => None,
        }
    }

    /// The last recorded status of each call, in call ref order.
    pub fn statuses(&self) -> Vec<Settled> {
        self.entries
            .iter()
            .map(|(call, (_, status))| Settled::new(call.clone(), status.clone()))
            .collect()
    }
}

/// The open undos of the run `events`, from its report (issue #3048).
/// `None` when the run has no report, for example after a failure.
///
/// # Errors
///
/// A report that does not decode gives [`SOURCE_UNREADABLE`].
fn open_undos(events: &[WorkflowEvent]) -> Result<Option<Vec<OpenUndo>>, CompensationStatus> {
    #[derive(Deserialize)]
    struct Report {
        #[serde(default)]
        open_undos: Vec<OpenUndo>,
    }
    let output = events.iter().rev().find_map(|event| match event {
        WorkflowEvent::WorkflowCompleted { output } => Some(output),
        _ => None,
    });
    let Some(output) = output else {
        return Ok(None);
    };
    Report::deserialize(output)
        .map(|report| Some(report.open_undos))
        .map_err(|_| CompensationStatus::refused(SOURCE_UNREADABLE))
}

/// The code of a root that admits no post-terminal undo (V21). `None`
/// admits it.
///
/// A child run is no root (issue #3049). Its tree has a serializer of its
/// own, under the id of the topmost run. A second one under the child would
/// not read the statuses of the first, so a token could compensate twice.
fn root_refusal(root: &SourceRun) -> Option<&'static str> {
    if root.parent.is_some() {
        return Some(NOT_ROOT);
    }
    let (state, name) = (root.state.as_str(), root.workflow_name.as_str());
    let terminal = autumn_harvest::erase::is_terminal_state(state);
    let continued = state == "CONTINUED_AS_NEW";
    let migrated = matches!(state, "MIGRATED" | "MIGRATING");
    let durable = name == AGENT_WORKFLOW_NAME;
    if kernel::root_undoable(terminal, continued, migrated, durable) {
        None
    } else if durable {
        Some(DURABLE_AGENT)
    } else if continued {
        Some(ROOT_CONTINUED)
    } else if migrated {
        Some(ROOT_MIGRATED)
    } else {
        Some(ROOT_RUNNING)
    }
}

/// Admit the calls of `request` in the tree of `request.root` through
/// `source`, at the activity clock `now` (V21, issue #3048).
///
/// The admission reads, in this order:
///
/// 1. Each run of the tree, the asking run included. A run that does not
///    decode fails the whole admission with [`SOURCE_UNREADABLE`], which
///    leaves each token open.
/// 2. The root. A root that does not admit refuses every call with its
///    code. A failed read of the root gives its status to every call.
/// 3. Each run that a call names, through the parent walk of
///    [`read_source`]. The open undos of its report give its suffix. A
///    named call that is not open gives [`UNIT_COMMITTED`], or the status
///    of the token search, and no pass runs for it.
/// 4. Each token of a suffix. A token that a status settled with a success
///    has no step. A token that a status settled otherwise keeps its
///    status, and ends the pass. A token with an unfinished attempt gives
///    `InDoubt`, unless its inverse is idempotent (issue #2975). A token
///    with no bound, or a past one, gives `Expired`. Each other token is
///    admitted.
///
/// The JSON of the answer stays within `limit` bytes (lesson a). The
/// admission cuts the oldest steps of the last pass first.
pub async fn admit(
    source: &(impl Read + ?Sized),
    request: &AdmitRequest,
    now: Timestamp,
    limit: u64,
) -> Admission {
    // The run queues canonical refs only. An engine caller that skips the
    // run still gets one group per run (V20).
    let canonical_request = AdmitRequest::new(
        request.root.clone(),
        request.calls.iter().cloned().map(canonical).collect(),
    );
    let request = &canonical_request;
    let mut admission = Admission {
        now,
        earlier: Vec::new(),
        refused: Vec::new(),
        passes: Vec::new(),
    };
    let refuse_all = |admission: &mut Admission, status: &CompensationStatus| {
        admission.refused = request
            .calls
            .iter()
            .map(|call| Settled::new(call.clone(), status.clone()))
            .collect();
    };
    let mut fold = Fold::default();
    match earlier_runs(source, request).await {
        Ok(earlier) => {
            for settled in &earlier.settled {
                fold.record(&settled.call, settled.status.clone());
            }
            for call in &earlier.unfinished {
                fold.record_unfinished(call);
            }
        }
        Err(status) => {
            refuse_all(&mut admission, &status);
            fit(&mut admission, limit);
            return admission;
        }
    }
    let root = match read_source(source, &request.root, &request.root).await {
        Ok(root) => root,
        Err(status) => {
            refuse_all(&mut admission, &status);
            fit(&mut admission, limit);
            return admission;
        }
    };
    if let Some(code) = root_refusal(&root) {
        refuse_all(&mut admission, &CompensationStatus::refused(code));
        fit(&mut admission, limit);
        return admission;
    }
    let mut groups: Vec<(String, Vec<&CallRef>)> = Vec::new();
    for call in &request.calls {
        match groups.iter_mut().find(|(exec, _)| *exec == call.exec) {
            Some((_, calls)) => calls.push(call),
            None => groups.push((call.exec.clone(), vec![call])),
        }
    }
    for (exec, calls) in groups {
        admit_group(source, request, &exec, &calls, &fold, &mut admission).await;
    }
    // Only the statuses of the calls of this admission go back, so the
    // answer stays bounded by the request and its suffixes.
    let named = request.calls.iter();
    let stepped = admission
        .passes
        .iter()
        .flat_map(|pass| pass.steps.iter().map(|step| &step.call));
    let mut seen: Vec<&CallRef> = admission
        .earlier
        .iter()
        .map(|settled| &settled.call)
        .collect();
    let mut more = Vec::new();
    for call in named.chain(stepped) {
        if seen.contains(&call) {
            continue;
        }
        seen.push(call);
        if let Some(status) = fold.status(call) {
            more.push(Settled::new(call.clone(), status.clone()));
        }
    }
    admission.earlier.extend(more);
    fit(&mut admission, limit);
    admission
}

/// The byte length of the JSON of `admission`. A failed encode counts as
/// too large, so it fails closed.
fn admission_bytes(admission: &Admission) -> u64 {
    serde_json::to_vec(admission).map_or(u64::MAX, |bytes| {
        u64::try_from(bytes.len()).unwrap_or(u64::MAX)
    })
}

/// The most bytes of the JSON of one admission under the result cap `cap`.
/// A cap of zero is no cap, as in the engine.
#[must_use]
pub fn admission_limit(cap: u64) -> u64 {
    if cap == 0 {
        return MAX_ADMISSION_BYTES;
    }
    MAX_ADMISSION_BYTES.min(cap.saturating_sub(ADMISSION_ENVELOPE_BYTES))
}

/// Cut `admission` until its JSON fits in `limit` bytes (lesson a).
///
/// 1. The earlier statuses go first. Each step carries the status that it
///    needs, so only the report loses them.
/// 2. The oldest step of the last pass goes next, and the pass is marked
///    `cut`. A pass with no step left stays, so the run queues its named
///    call again.
/// 3. With no step left in any pass, the run could make no progress. Each
///    cut pass then gives [`ADMISSION_TOO_LARGE`] to its named call. The
///    token stays open.
/// 4. The refusals go last. A named call with no status stays open.
pub fn fit(admission: &mut Admission, limit: u64) {
    while admission_bytes(admission) > limit && admission.earlier.pop().is_some() {}
    while admission_bytes(admission) > limit {
        let last = admission
            .passes
            .iter_mut()
            .rev()
            .find(|pass| !pass.steps.is_empty());
        let Some(pass) = last else {
            break;
        };
        pass.steps.pop();
        pass.cut = true;
    }
    let stuck = admission.passes.iter().all(|pass| pass.steps.is_empty());
    if stuck && admission.passes.iter().any(|pass| pass.cut) {
        for pass in std::mem::take(&mut admission.passes) {
            let status = CompensationStatus::refused(ADMISSION_TOO_LARGE);
            admission.refused.push(Settled::new(pass.named, status));
        }
    }
    while admission_bytes(admission) > limit && admission.refused.pop().is_some() {}
    if admission_bytes(admission) > limit {
        tracing::warn!(limit, "an admission does not fit in the result cap");
    }
}

/// Admit the named `calls` of the run `exec` (issue #3048). The steps of
/// its pass go into `admission`.
async fn admit_group(
    source: &(impl Read + ?Sized),
    request: &AdmitRequest,
    exec: &str,
    calls: &[&CallRef],
    fold: &Fold,
    admission: &mut Admission,
) {
    let refuse = |admission: &mut Admission, status: &CompensationStatus| {
        for call in calls {
            admission
                .refused
                .push(Settled::new((*call).clone(), status.clone()));
        }
    };
    let run = match read_source(source, &request.root, exec).await {
        Ok(run) => run,
        Err(status) => return refuse(admission, &status),
    };
    if run.workflow_name == AGENT_WORKFLOW_NAME {
        return refuse(admission, &CompensationStatus::refused(DURABLE_AGENT));
    }
    let open = match open_undos(&run.events) {
        Ok(open) => open.unwrap_or_default(),
        Err(status) => return refuse(admission, &status),
    };
    let place = |call: &CallRef| {
        open.iter()
            .position(|undo| undo.step == call.step && undo.call_id == call.call_id)
    };
    let mut oldest: Option<usize> = None;
    for call in calls {
        if let Some(at) = place(call) {
            oldest = Some(oldest.map_or(at, |seen| seen.min(at)));
            continue;
        }
        // A call that is not open has no pass. Its token search says why:
        // a ref with no token, or a token whose unit a pivot committed.
        let status = match own_forward_call(&run, call) {
            Ok(_) => CompensationStatus::refused(UNIT_COMMITTED),
            Err(status) => status,
        };
        admission
            .refused
            .push(Settled::new((*call).clone(), status));
    }
    let Some(oldest) = oldest else {
        return;
    };
    let named = CallRef::new(exec, open[oldest].step, open[oldest].call_id.clone());
    let mut steps = Vec::new();
    for undo in open[oldest..].iter().rev() {
        let call = CallRef::new(exec, undo.step, undo.call_id.clone());
        let step = admit_token(&run, &call, fold, admission.now);
        match &step.status {
            None => steps.push(step),
            // A settled success changes nothing in the pass (V22). Its
            // status still goes back, so the report names it.
            Some(status) if kernel::compensated(status.kernel()) => {
                admission
                    .earlier
                    .push(Settled::new(step.call, status.clone()));
            }
            // Any other status ends the pass, so no older step follows.
            Some(_) => {
                steps.push(step);
                break;
            }
        }
    }
    admission.passes.push(AdmitPass {
        named,
        steps,
        cut: false,
    });
}

/// The step of the open token `call` of the run `run` (V21). A token that
/// a reset or a fork copied gives [`COPIED_TOKEN`](super::COPIED_TOKEN).
///
/// An earlier run can hold an attempt with no recorded result (issue
/// #2975). Its inverse may have landed, so a token that is not admitted
/// after it gives `InDoubt`, never `Expired`. The compensate activity reads
/// a clock miss after an earlier start in the same way.
fn admit_token(run: &SourceRun, call: &CallRef, fold: &Fold, now: Timestamp) -> AdmitStep {
    let step = |status: Option<CompensationStatus>, valid_until: Option<Timestamp>| AdmitStep {
        call: call.clone(),
        status,
        valid_until,
    };
    if let Some(status) = fold.settled(call) {
        return step(Some(status.clone()), None);
    }
    let token = match own_forward_call(run, call) {
        Ok((_, token)) => token,
        Err(status) => return step(Some(status), None),
    };
    let until = token.valid_until();
    let unfinished = fold.unfinished(call);
    let admitted = kernel::token_undoable(
        true,
        fold.state(call),
        unfinished,
        token.idempotent_inverse(),
        until.map(Timestamp::as_millisecond),
        now.as_millisecond(),
    );
    if admitted {
        step(None, until)
    } else if unfinished > 0 {
        step(Some(CompensationStatus::InDoubt), None)
    } else {
        step(Some(CompensationStatus::Expired), None)
    }
}

/// The statuses and the unfinished attempts of every earlier run of the
/// tree of `request` (V20).
///
/// # Errors
///
/// A failed list or read, or a run that does not decode, gives
/// [`SOURCE_UNREADABLE`].
async fn earlier_runs(
    source: &(impl Read + ?Sized),
    request: &AdmitRequest,
) -> Result<Earlier, CompensationStatus> {
    let unreadable = || CompensationStatus::refused(SOURCE_UNREADABLE);
    let id = compensation_workflow_id(&request.root);
    let runs = source
        .runs(AGENT_COMPENSATION_WORKFLOW, &id)
        .await
        .map_err(|why| {
            tracing::warn!(root = %request.root, reason = %why, "the earlier compensation runs could not be listed");
            unreadable()
        })?;
    let mut found = Earlier::default();
    // The asking run is read too. Its own compensates then count, so a pass
    // that the result cap cut goes on from where it stopped. The run awaits
    // each compensate before it admits again, so none of its own attempts is
    // unfinished here.
    for exec in runs {
        let run = match source.run(exec).await {
            Ok(Some(run)) => run,
            // Retention deleted the run, so it holds nothing to read.
            Ok(None) => continue,
            Err(why) => {
                tracing::warn!(exec = %exec, reason = %why, "an earlier compensation run could not be read");
                return Err(unreadable());
            }
        };
        let earlier = earlier_statuses(&run.events)?;
        found.settled.extend(earlier.settled);
        found.unfinished.extend(earlier.unfinished);
    }
    Ok(found)
}

/// `call` with its run in the canonical form of an execution id (V20).
///
/// A UUID parses from upper case, the simple form, braces and `urn:uuid:`.
/// Each spelling names the same run, so the queue, the groups and the fold
/// must key on one form. Otherwise a second spelling reads as a new call
/// and compensates a settled token again. A run that does not parse stays
/// as it is, and no source run matches it.
#[must_use]
pub fn canonical(call: CallRef) -> CallRef {
    match call.exec.parse::<ExecutionId>() {
        Ok(exec) => CallRef {
            exec: exec.to_string(),
            ..call
        },
        Err(_) => call,
    }
}

/// Whether the run keeps the call `call` of a request (lesson d). The ref
/// names its run by an execution id, and a call id of 1 to
/// [`MAX_CALL_ID_BYTES`] bytes.
fn valid_call(call: &CallRef) -> bool {
    call.exec.parse::<ExecutionId>().is_ok()
        && !call.call_id.is_empty()
        && call.call_id.len() <= MAX_CALL_ID_BYTES
}

/// Why a route refuses the undo request `request` of a tree, or `None`
/// (issue #3049, lesson d).
///
/// A request names 1 to [`MAX_QUEUED_CALLS`] calls, and the run keeps each
/// one. The run applies the same rule to each request that it reads, so an
/// engine call that skips the route names no other call. The actor is not
/// checked, because the route stamps its own.
#[must_use]
pub fn tree_request_refusal(request: &super::TreeUndoRequest) -> Option<String> {
    if request.calls.is_empty() {
        return Some("the request names no call".to_owned());
    }
    if request.calls.len() > MAX_QUEUED_CALLS {
        return Some(format!(
            "the request names {} calls, and the limit is {MAX_QUEUED_CALLS}",
            request.calls.len()
        ));
    }
    request
        .calls
        .iter()
        .position(|call| !valid_call(call))
        .map(|at| {
            format!(
                "call {at} must name its run by an execution id, and a call id of 1 to \
             {MAX_CALL_ID_BYTES} bytes"
            )
        })
}

/// The calls of the requests `payloads`, in arrival order, with no repeat,
/// and the calls that a person asked for (issue #3050). Each call names
/// its run in the [`canonical`] form.
///
/// A payload that does not decode names no call. Nor does a ref whose run
/// is not an execution id, or whose call id is empty or longer than
/// [`MAX_CALL_ID_BYTES`] (lesson d).
///
/// A person asked for each call of a request with a `requested_by`. The
/// post-terminal route stamps its audit actor there. An engine call that
/// stamps no actor is unattended, so its compensation never waits for the
/// user to connect an account.
pub fn requested(payloads: Vec<Value>) -> (Vec<CallRef>, Vec<CallRef>) {
    let mut calls: Vec<CallRef> = Vec::new();
    let mut attended: Vec<CallRef> = Vec::new();
    for payload in payloads {
        let Ok(request) = serde_json::from_value::<super::TreeUndoRequest>(payload) else {
            tracing::warn!("an undo request of a tree did not decode");
            continue;
        };
        let person = request
            .requested_by
            .as_deref()
            .is_some_and(|by| !by.is_empty());
        for call in request.calls {
            if !valid_call(&call) {
                tracing::warn!("an undo request of a tree names a call that is not valid");
                continue;
            }
            let call = canonical(call);
            if person && !attended.contains(&call) {
                attended.push(call.clone());
            }
            if !calls.contains(&call) {
                calls.push(call);
            }
        }
    }
    (calls, attended)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::super::TreeUndoRequest;
    use super::*;

    fn call(at: u32) -> CallRef {
        CallRef::new("0190f5a8-0000-7000-8000-000000000001", at, format!("w{at}"))
    }

    fn step(at: u32) -> AdmitStep {
        AdmitStep {
            call: call(at),
            status: None,
            valid_until: None,
        }
    }

    fn admission(steps: u32) -> Admission {
        Admission {
            now: Timestamp::UNIX_EPOCH,
            earlier: Vec::new(),
            refused: Vec::new(),
            passes: vec![AdmitPass {
                named: call(0),
                steps: (0..steps).rev().map(step).collect(),
                cut: false,
            }],
        }
    }

    /// Lesson d. A ref whose run is not an execution id, or whose call id
    /// is too long, names no call. A repeat names its call once.
    #[test]
    fn a_request_names_only_valid_calls_once() {
        let good = call(1);
        let long = CallRef::new(good.exec.clone(), 1, "x".repeat(MAX_CALL_ID_BYTES + 1));
        let foreign = CallRef::new("not-a-run", 1, "w1");
        let payload = json!({ "calls": [good, long, foreign, good] });
        assert_eq!(requested(vec![payload, json!("junk")]).0, [good]);
    }

    /// Issue #3050. A request with a `requested_by` marks its valid calls
    /// as asked for by a person. A request with no actor, or an empty one,
    /// marks none. A dropped call is never marked.
    #[test]
    fn only_a_request_with_an_actor_marks_its_calls_attended() {
        let (one, two) = (call(1), call(2));
        let foreign = CallRef::new("not-a-run", 1, "w1");
        let person = serde_json::to_value(
            TreeUndoRequest::new(vec![one.clone(), foreign]).requested_by("ops"),
        )
        .expect("encodes");
        let engine =
            serde_json::to_value(TreeUndoRequest::new(vec![two.clone()])).expect("encodes");
        let empty = json!({ "calls": [two], "requested_by": "" });
        let (calls, attended) = requested(vec![person, engine, empty]);
        assert_eq!(calls, [one.clone(), two]);
        assert_eq!(attended, [one]);
    }

    /// Issue #3049, lesson d. The route refuses a request that names no
    /// call, too many calls, or a call that the run would drop. A valid
    /// request passes, whatever actor it names.
    #[test]
    fn a_route_refuses_a_request_with_no_valid_call() {
        let good = call(1);
        let request = |calls: Vec<CallRef>| TreeUndoRequest::new(calls).requested_by("forger");
        assert_eq!(tree_request_refusal(&request(vec![good.clone()])), None);
        let at_cap = (0..MAX_QUEUED_CALLS)
            .map(|n| call(u32::try_from(n).unwrap()))
            .collect();
        assert_eq!(tree_request_refusal(&request(at_cap)), None);
        let over = (0..=MAX_QUEUED_CALLS)
            .map(|n| call(u32::try_from(n).unwrap()))
            .collect();
        let empty = CallRef::new(good.exec.clone(), 1, "");
        let long = CallRef::new(good.exec.clone(), 1, "x".repeat(MAX_CALL_ID_BYTES + 1));
        let foreign = CallRef::new("not-a-run", 1, "w1");
        for refused in [
            request(Vec::new()),
            request(over),
            request(vec![good.clone(), empty.clone()]),
            request(vec![long]),
            request(vec![foreign]),
        ] {
            let why = tree_request_refusal(&refused).expect("refused");
            assert_ne!(why, "", "a refusal names its reason");
        }
        let payload = json!({ "calls": [good, empty] });
        assert_eq!(requested(vec![payload]).0, [good], "the run drops it too");
    }

    /// Lesson a. The admission cuts the oldest steps of a pass until its
    /// JSON fits, and marks the pass cut. The newest step stays first.
    #[test]
    fn a_pass_too_large_for_the_cap_keeps_its_newest_steps() {
        let mut cut = admission(40);
        let limit = admission_bytes(&admission(10));
        fit(&mut cut, limit);
        assert!(admission_bytes(&cut) <= limit);
        let pass = &cut.passes[0];
        assert!(pass.cut);
        assert!(!pass.steps.is_empty() && pass.steps.len() < 40);
        assert_eq!(pass.steps[0].call, call(39), "the newest step stays");
        assert_eq!(cut.refused, []);

        let mut whole = admission(10);
        fit(&mut whole, limit);
        assert!(!whole.passes[0].cut, "a pass that fits is not cut");
        assert_eq!(whole.passes[0].steps.len(), 10);
    }

    /// With no room for one step, the run could make no progress. The
    /// named call gets `admission_too_large`, and its token stays open.
    #[test]
    fn a_pass_with_no_room_for_one_step_is_refused_open() {
        let mut stuck = admission(3);
        let status = CompensationStatus::refused(ADMISSION_TOO_LARGE);
        let mut refused = admission(0);
        refused.passes.clear();
        refused.refused.push(Settled::new(call(0), status.clone()));
        let limit = admission_bytes(&refused);
        fit(&mut stuck, limit);
        assert_eq!(stuck.passes, []);
        assert_eq!(stuck.refused, [Settled::new(call(0), status.clone())]);
        assert!(!status.settles(), "the token stays open");
    }

    /// Each spelling of one execution id names one call (V20). The run keys
    /// the queue and the fold on the canonical form, so a second spelling
    /// never reopens a settled token.
    #[test]
    fn each_spelling_of_a_run_names_one_call() {
        let canonical = call(1);
        let spellings = [
            canonical.exec.to_uppercase(),
            canonical.exec.replace('-', ""),
            format!("{{{}}}", canonical.exec),
            format!("urn:uuid:{}", canonical.exec),
        ];
        let mut calls = vec![canonical.clone()];
        calls.extend(
            spellings
                .iter()
                .map(|exec| CallRef::new(exec.clone(), 1, "w1")),
        );
        let payload = json!({ "calls": calls });
        assert_eq!(requested(vec![payload]).0, std::slice::from_ref(&canonical));

        let mut fold = Fold::default();
        let upper = CallRef::new(spellings[0].clone(), 1, "w1");
        fold.record(&upper, CompensationStatus::Restored);
        assert_eq!(
            fold.settled(&canonical),
            Some(&CompensationStatus::Restored)
        );
        for exec in &spellings {
            let other = CallRef::new(exec.clone(), 1, "w1");
            assert_eq!(fold.state(&other), TokenState::Settled, "{exec}");
        }
        assert_eq!(fold.statuses()[0].call, canonical);
    }

    /// A compensate whose last attempt timed out may have run its inverse,
    /// so it reads `InDoubt`, as a failed one does (V20).
    #[test]
    fn a_timed_out_compensate_reads_in_doubt() {
        use autumn_harvest::error::TimeoutType;
        use autumn_harvest::types::ActivityExecId;
        let activity_id = ActivityExecId::new();
        let request = CompensateRequest::new(call(1).exec, call(1));
        let events = vec![
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: COMPENSATE.to_owned(),
                input: serde_json::to_value(&request).expect("encodes"),
                queue: "default".to_owned(),
                result_cap: None,
            },
            WorkflowEvent::ActivityTimedOut {
                activity_id,
                timeout_type: TimeoutType::ScheduleToClose,
            },
        ];
        assert_eq!(
            earlier_statuses(&events),
            Ok(Earlier {
                settled: vec![Settled::new(call(1), CompensationStatus::InDoubt)],
                unfinished: Vec::new(),
            })
        );
    }

    /// Issue #2975. A compensate with no recorded result, started or not,
    /// is an unfinished attempt of its canonical call. The fold counts it,
    /// and gives the call no status.
    #[test]
    fn a_compensate_with_no_result_is_an_unfinished_attempt() {
        use autumn_harvest::types::ActivityExecId;
        let attempt = |call: CallRef| WorkflowEvent::ActivityScheduled {
            activity_id: ActivityExecId::new(),
            name: COMPENSATE.to_owned(),
            input: serde_json::to_value(CompensateRequest::new(call.exec.clone(), call))
                .expect("encodes"),
            queue: "default".to_owned(),
            result_cap: None,
        };
        let upper = CallRef::new(call(1).exec.to_uppercase(), 1, "w1");
        let events = vec![attempt(call(1)), attempt(upper)];
        let earlier = earlier_statuses(&events).expect("the history reads");
        assert_eq!(earlier.settled, []);
        assert_eq!(earlier.unfinished, [call(1), call(1)]);

        let mut fold = Fold::default();
        for call in &earlier.unfinished {
            fold.record_unfinished(call);
        }
        assert_eq!(fold.unfinished(&call(1)), 2);
        assert_eq!(fold.unfinished(&call(2)), 0);
        assert_eq!(fold.state(&call(1)), TokenState::Open);
        assert_eq!(fold.statuses(), []);
    }

    /// The admission limit is the lower of the fixed bound and the result
    /// cap less its envelope. A cap of zero is no cap.
    #[test]
    fn the_admission_limit_follows_the_result_cap() {
        assert_eq!(admission_limit(0), MAX_ADMISSION_BYTES);
        assert_eq!(admission_limit(u64::MAX), MAX_ADMISSION_BYTES);
        assert_eq!(admission_limit(1000), 1000 - ADMISSION_ENVELOPE_BYTES);
        assert_eq!(admission_limit(10), 0);
    }
}
