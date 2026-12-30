//! The agent loop as a workflow.
//!
//! The loop is ordinary Rust. Durability comes from the awaits:
//!
//! - [`agent_model_turn`] — one model call and the policy decisions.
//! - [`agent_tool_call`] — one tool call.
//! - [`agent_approval_notice`] — one notice before an approval wait.
//! - [`agent_authorization_notice`] — one notice before a connect wait
//!   (issue #2954).
//! - an approval signal with a deadline, for a call the policy gates.
//! - [`agent_memory_snapshot`] — the frozen memory of a segment.
//! - [`agent_deliver`] — one report to the delivery.
//! - a durable timer, before a follow-up segment.
//!
//! Each await records its result in history. Replay reads the result back, so
//! a restart does not pay for a model call again, run a tool again, or send a
//! report twice. The transcript is a projection of history, not state the
//! worker must hold.
//!
//! The loop reads no clock and no state outside its input and the recorded
//! results. That keeps replay deterministic.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use autumn_harvest::llm_budget::LlmBudgetExceeded;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;

use crate::agent::{
    AGENT_WORKFLOW_NAME, AgentId, AgentOp, INTERRUPT_SIGNAL, PeerEnvelope, PeerReply, STEER_SIGNAL,
    Steer,
};
use crate::agent::{
    agent_info, agent_memory_count_info, agent_memory_reset_info, agent_profile_info,
    agent_profile_overlay_info, agent_transcript_count_info, agent_transcript_erase_info,
    agent_workspace_floor_info, agent_workspace_reset_info, agent_workspace_retain_info,
};
use crate::answer_check::{self, Checked};
use crate::approval::{Approval, Decision, approval_signal, await_decision, decode_decision};
use crate::authorization::{
    self, AUTHORIZATION_REQUIRED, AskStep, AuthorizationAnswer, AuthorizationRequest, ResumeStep,
    WaitEnd, authorization_signal,
};
use crate::bounds::{
    RoundBudget, full_round_resets, json_len, reaches_percent, reset_due, sibling_cap,
};
use crate::connect_waits::AUTHORIZATION_ATTR;
use crate::context_reset::{self, ProgressNotes, SAVE_PROGRESS_TOOL};
use crate::delivery::{
    ParkedAuthorization, ParkedCall, Report, ReportSource, cut_arguments, report_text,
};
use crate::draw::Draw;
use crate::fan_out_plan::{Fit, Step, fan_out_plan};
use crate::flow::Released;
use crate::followup::{self, FOLLOWUP_TOOL, Followups, Planned};
use crate::harness::{
    AgentHarness, Attempt, CacheTenant, Caller, REASON_CUT_BYTES, TRUNCATED, cut_bytes,
    max_tool_result_bytes, truncate, truncate_flagged,
};
use crate::heartbeat::{HeartbeatTask, agent_heartbeat_info};
use crate::loop_guard::{LoopTracker, LoopVerdict, warning_note};
use crate::memory::{
    MEMORY_TOOL, MemoryBlock, MemoryOp, MemoryScope, MemorySnapshot, MemoryTool,
    READ_ONLY_SNAPSHOT_PATCH, SnapshotAccess, apply_to, edit_result,
};
use crate::mesh::{
    DELEGATE_TOOL, DelegateArgs, DelegationRecord, INVALID_NAME, Mandate, Peer, Refusal,
    SerialReason, delegate_definition, sample_cap, valid_name,
};
use crate::mesh_control::{MESH_ATTR, MESH_BUDGET_EXCEEDED, MeshBudgetExceeded};
use crate::message::{
    ChatMessage, ChatRole, ContentPart, RunId, StopReason, TokenUsage, ToolCall, ToolDefinition,
};
use crate::policy::ToolDecision;
use crate::reversibility::kernel::{self, Gate, Pass};
use crate::reversibility::landing::{Reached, fold_accepted, read_kind, sent_unknown};
use crate::reversibility::made::{self, Made};
use crate::reversibility::metrics;
use crate::reversibility::pending::{self, pending_decision};
use crate::reversibility::pivot::{UnitState, pivot_load};
use crate::reversibility::registry::{
    Entry as RegistryEntry, HeadWalk, Held, HeldUndo, NOT_TAIL, NoteLine, Plan, READBACK_SECS,
    Registry, UNIT_COMMITTED, WorkspaceLink, undo_note,
};
use crate::reversibility::{
    Bound, CAPTURE_FAILED, CAPTURE_TOO_LARGE, COMPENSATE_ATTEMPTS, CallClass, CallRef,
    CaptureRequest, Captured, Case, Classified, CompensateRequest, Compensated, CompensationStatus,
    Demotion, Found, Modifiers, NO_DECISION, OutcomeKind, Own, Precondition, ReconcileRequest,
    RevCounters, RevMode, RevRun, RevTurn, Reversibility, Role, RunRules, SPECULATIVE,
    UNKNOWN_OUTCOME_ATTR, UndoIntent, UndoPark, UndoRequest, UndoToken, UnknownCause, Unresolved,
    Unresolveds, Violation, Waiver, WaiverSource, bounds, demote, found_with_undo, is_demoted,
    mandate_waivers, merged, native_key, read_capture, read_mode, read_turn, reconcile_signal,
    refusal_text, rev_call, routes_to_effect, run_rule, segment_waivers, table_term,
    undo_authorization_name, workflow_run,
};
use crate::sampling::{MAX_SWEEP_REASON_BYTES, SWEEP_WORKFLOW_NAME, SweepInput, SweepReport};
use crate::skill::{self, LOAD_SKILL_TOOL};
use crate::sweep_tool::{self, SWEEP_TOOL, SweepTool};
use crate::tool::ToolEffect;
use crate::transcript::{KeptWindow, PREFIX_MISSING, PrefixRef, Sent, TRANSCRIPT_DELTA_PATCH};
use crate::types::{
    AgentReport, AgentStop, AgentTask, MAX_PARALLEL_CHILDREN, ModelTurn, ModelTurnRequest,
    RunIdSource, ToolCallRequest, ToolOutcome, without_system,
};
use crate::window::{Window, request_len};
use crate::workspace::WorkspaceMount;
use autumn_harvest::durable_promise::PromiseSettlement;
use autumn_harvest::entity::{ENTITY_OP_SIGNAL, EntityMessage};

/// The replay gate of the final-turn delivery and the raw follow-up length.
const FINAL_TURN_PATCH: &str = "agent_final_turn_rules";

/// The gate of the `unattended` field of a model-turn request (issue
/// #2929). Strict replay compares the raw input of each activity. A history
/// from before the gate recorded no field, so it replays without one.
const UNATTENDED_TURN_PATCH: &str = "agent_unattended_turn";

/// The gate for `report_failure` on fan-out children (issue #2328). The flag is
/// part of the recorded child input. A history from before the gate replays
/// with the old input.
const CHILD_FAILURE_REPORT_PATCH: &str = "agent_child_failure_report";

/// The gate of the `sample` argument of `delegate`. A history from before
/// the gate refused such a call as `invalid_arguments`, so its replay still
/// does. The gate runs only for a call with a sample, so a plain call
/// records no marker.
const DELEGATE_SAMPLE_PATCH: &str = "agent_delegate_sample";

/// The gate of the `sample` argument in the schema of the `delegate` tool.
/// A history from before the gate recorded each model input with the old
/// schema, so its replay keeps it.
const DELEGATE_SAMPLE_SCHEMA_PATCH: &str = "agent_delegate_sample_schema";

/// The cut of a delegation answer in a history from before issue #2481.
///
/// Such a history recorded its peer lookup with no `answer_limit`. Its run
/// replays with this cut and with no `truncated` key. A new lookup always
/// holds a limit, so a new run never reads this value.
const LEGACY_ANSWER_LIMIT: usize = 8_000;

/// The gate of the rules for a tool round over the cap (issue #2461). The
/// loop asks it only where a new rule changes the branch: a round that
/// resets, and a stopped save round. A history recorded before the gate
/// holds no marker there, so it replays as it ran.
const RESET_ON_FULL_PATCH: &str = "agent_reset_on_full_round";

/// The gate of the approval notice. A history from before the gate holds no
/// notice before its approval waits, so its replay sends none. The loop asks
/// the gate only for a gated call, so each other run records no marker.
const APPROVAL_NOTICE_PATCH: &str = "agent_approval_notice";

/// The patch that gates the verdict of a durable peer with no reply (issue
/// #2484). It gates the model text, the record verdict and the decode of a
/// value that is not a reply. A history from before the gate keeps each of
/// them, so its replay holds.
///
/// A sent message asks the gate before its wait. A run that waits across
/// the upgrade then reads no marker, so it keeps the old shape. The strict
/// replayer of the test engine refuses a marker right after a fired wait
/// deadline. So the gate cannot come after the wait.
const REPLY_VERDICT_PATCH: &str = "agent_peer_reply_verdict";

/// The gate of the verdict on each row of a `sweep` result (issue #3100).
/// The rows are part of the next model input, which history records. A
/// history from before the gate replays with rows that hold no verdict.
const SWEEP_ROW_VERDICT_PATCH: &str = "agent_sweep_row_verdict";

/// A signal name that no client sends. A probe of it claims nothing.
///
/// The probe moves each signal that waits at the end of history into the
/// signal buffer. The patch gate reads a gate with only signals after it as a
/// recorded position, and takes the old branch. A decision left over from an
/// earlier wait would then hide the notice. After the probe, the gate sees the
/// real end of history.
const APPROVAL_NOTICE_PROBE: &str = "agent.approval_notice.probe";

/// The side effect that records whether the input of a reconcile fits the
/// caps (issue #3023).
///
/// A schedule over a cap records nothing. A replay after a cap change could
/// then schedule the reconcile. The recorded answer keeps the choice the
/// same on each replay.
const RECONCILE_FITS: &str = "agent.reversibility.reconcile_fits";

/// The id prefix of the timer before a readback (issue #3042). The id ends
/// with the run id.
pub(crate) const READBACK_TIMER: &str = "agent.reversibility.readback";

/// The side effect that records whether the input of a capture fits the
/// caps (issue #3036). It keeps the choice the same on each replay, as
/// [`RECONCILE_FITS`] does. An input over a cap refuses the capture.
const CAPTURE_FITS: &str = "agent.reversibility.capture_fits";

/// The side effect that records whether the notice input fits the caps.
///
/// A schedule over a cap records nothing. The wait after it would then meet a
/// replay that expects the notice. The recorded answer keeps the choice the
/// same on each replay, also after a cap change.
const APPROVAL_NOTICE_FITS: &str = "agent.approval_notice.fits";

/// The gate of the connect wait (issue #2954). A history from before the
/// gate read a call that asks as a plain error, so its replay keeps that
/// branch. The loop asks the gate only for a call that asks, so each other
/// run records no marker.
const AUTHORIZATION_PATCH: &str = "agent_tool_authorization";

/// The patch that fits the skill list to the request cap (issue #3163). A
/// history from before it lists every skill in full.
const SKILL_LISTING_FIT_PATCH: &str = "agent_skill_listing_fit";

/// The signal probe of the connect wait. See [`APPROVAL_NOTICE_PROBE`].
const AUTHORIZATION_PROBE: &str = "agent.authorization.probe";

/// The side effect that records whether the notice input of a connect wait
/// fits the caps. See [`APPROVAL_NOTICE_FITS`].
const AUTHORIZATION_NOTICE_FITS: &str = "agent.authorization_notice.fits";

/// The answer to a call whose connect wait an interrupt ended.
const INTERRUPTED_AUTHORIZATION: &str =
    "the call did not run: a person interrupted this op while it waited for an account";

/// The registered workflow name.
pub const WORKFLOW_NAME: &str = "agent_loop";

/// The state of one agent run, carried across its segments. Every field is
/// rebuilt from history on replay.
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool is a replay gate or a flag of the run, and each is read on its own"
)]
pub(crate) struct Progress {
    pub(crate) run_id: String,
    pub(crate) messages: Window,
    /// Tokens of the whole run, earlier segments and delegations included.
    pub(crate) usage: TokenUsage,
    /// The priced cost of the same calls, in millionths of a US dollar.
    pub(crate) cost_usd_micros: u64,
    /// Tool rounds of this segment. `max_steps` bounds it.
    pub(crate) steps: u32,
    /// Tool rounds of the earlier segments. Tool steps add it, so they never
    /// repeat across segments.
    pub(crate) step_base: u32,
    /// Tool calls of the whole run.
    pub(crate) tool_calls: u32,
    /// Tool rounds of every agent under this one. They do not count against
    /// `max_steps`, which bounds each agent alone.
    pub(crate) delegated_steps: u32,
    /// Tool calls of every agent under this one.
    pub(crate) delegated_tool_calls: u32,
    /// The reversibility counters of the fan-out children under this run,
    /// from their reports (issue #2998). An inline child counts in the
    /// shared tree, so only its own fan-out children count here.
    pub(crate) delegated_rev: RevCounters,
    pub(crate) last_text: String,
    /// The text of the turn that ended the segment with no tool calls. It is
    /// `None` when the segment ended any other way.
    pub(crate) answer: Option<String>,
    /// The loop guard history of the whole run.
    pub(crate) tracker: LoopTracker,
    /// The follow-up that this segment booked.
    pub(crate) followup: Option<Planned>,
    /// Follow-ups that ran before this segment.
    pub(crate) chain: u32,
    /// The run records the final-turn marker. An older history does not, and
    /// replays under the rules it ran with.
    pub(crate) final_turn_rules: bool,
    /// The run records the unattended marker, so its model-turn requests
    /// carry `unattended` (issue #2929). An older history does not.
    pub(crate) unattended_turns: bool,
    /// The steer book of a durable agent segment. `None` takes no steer.
    pub(crate) steer: Option<SteerBook>,
    /// An interrupt ended the work of this segment (issue #2265).
    pub(crate) interrupted: bool,
    /// Send each turn as a delta on the last window (issue #2264).
    pub(crate) delta: bool,
    /// The last window that a turn sent, when `delta` is on.
    pub(crate) sent: Option<Sent>,
    /// The messages of `sent` from before this segment. The prefix check of
    /// the segment reads them in place of a hash.
    pub(crate) kept_window: Option<Arc<KeptWindow>>,
    /// The window of `sent` is a prefix of `messages`. It holds from the
    /// prefix check of a segment to its end, because a segment only adds
    /// messages. A reset starts another window, and it clears `sent`.
    pub(crate) sent_is_prefix: bool,
    /// The memory blocks of a durable agent with state memory (issue
    /// #2273). The workflow runs the `memory` tool on them.
    pub(crate) memory: Option<Vec<MemoryBlock>>,
    /// A mesh budget refused a turn. The period ends then, in epoch
    /// milliseconds (issue #2272).
    pub(crate) parked_until: Option<i64>,
    /// The workspace of the run and its head (issue #2274). A tool call that
    /// changes the workspace moves the head.
    pub(crate) workspace: Option<WorkspaceMount>,
    /// The notes and the context resets of the run (issue #2453).
    pub(crate) reset: ResetState,
    /// The steer messages of this segment. A reset keeps them, so a reset
    /// never drops a message from a person.
    pub(crate) steers: Vec<ChatMessage>,
    /// The admitted answer check of the run (issue #2442).
    pub(crate) check: Option<answer_check::ActiveCheck>,
    /// The reason of each answer that the check rejected, follow-ups
    /// included.
    pub(crate) rejections: Vec<String>,
}

/// The notes and the context resets of one run (issue #2453).
#[derive(Debug, Default)]
pub(crate) struct ResetState {
    /// The context resets of the run, follow-ups included.
    pub(crate) count: u32,
    /// The notes of the last `save_progress` call that passed its checks.
    pub(crate) notes: Option<ProgressNotes>,
    /// Show the notes after the input of each segment. Only a durable agent
    /// sets it, because its transcript holds no copy of the notes.
    pub(crate) restore: bool,
    /// The last turn was the save turn of a reset. The reset runs before
    /// the next request.
    pub(crate) pending: bool,
    /// The booking that woke this segment, with its result. Each reset of
    /// the segment keeps it, because the wake message points at it.
    pub(crate) woken_by: Option<[ChatMessage; 2]>,
    /// The tool round over the cap that made the next reset due, with its
    /// answers (issue #2461). The reset window keeps it, so the model sees
    /// which calls ran. The reset clears it.
    pub(crate) kept: Option<[ChatMessage; 2]>,
}

/// The steer messages of a durable agent (issue #2265).
///
/// A client sends a steer as a steer signal and as an op with one message
/// id. A running segment takes the signal, so the op is then a no-op. An op
/// that runs first marks its id, so its signal is then a no-op.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct SteerBook {
    /// Ids of steer signals that a segment took. Their ops are no-ops.
    pub steered: std::collections::VecDeque<String>,
    /// Ids of steer ops that ran. Their signals are no-ops.
    pub ran: std::collections::VecDeque<String>,
}

impl SteerBook {
    /// The most ids that each list keeps. A full list drops its oldest id.
    pub const MAX_IDS: usize = 256;

    /// Take the id `id` from `list`. Returns `true` when it was there.
    pub(crate) fn take(list: &mut std::collections::VecDeque<String>, id: &str) -> bool {
        list.iter()
            .position(|held| held == id)
            .and_then(|at| list.remove(at))
            .is_some()
    }

    /// Add `id` to `list`. A full list drops its oldest id.
    pub(crate) fn note(list: &mut std::collections::VecDeque<String>, id: String) {
        if list.len() >= Self::MAX_IDS {
            list.pop_front();
        }
        list.push_back(id);
    }
}

impl Progress {
    /// A run with `run_id` that continues `messages`.
    pub(crate) fn new(run_id: String, messages: Vec<ChatMessage>) -> Self {
        Self {
            run_id,
            messages: messages.into(),
            usage: TokenUsage::default(),
            cost_usd_micros: 0,
            steps: 0,
            step_base: 0,
            tool_calls: 0,
            delegated_steps: 0,
            delegated_tool_calls: 0,
            delegated_rev: RevCounters::default(),
            last_text: String::new(),
            answer: None,
            tracker: LoopTracker::default(),
            followup: None,
            chain: 0,
            final_turn_rules: false,
            unattended_turns: false,
            steer: None,
            interrupted: false,
            delta: false,
            sent: None,
            kept_window: None,
            sent_is_prefix: false,
            memory: None,
            parked_until: None,
            workspace: None,
            reset: ResetState::default(),
            steers: Vec::new(),
            check: None,
            rejections: Vec::new(),
        }
    }

    /// Add one model turn to the transcript. Its text becomes the answer.
    fn push_assistant(&mut self, turn: &ModelTurn) {
        let text = turn.text();
        if !text.trim().is_empty() {
            self.last_text = text;
        }
        self.messages.push(ChatMessage {
            role: ChatRole::Assistant,
            content: turn.content.clone(),
        });
    }

    /// Take the messages of `sent` for the prefix check of the next segment.
    ///
    /// Call it when the segment ends: it moves the messages out of the run. A
    /// segment that stopped before its prefix check keeps the window that it
    /// got.
    pub(crate) fn take_kept_window(&mut self, sent: Option<&Sent>) -> Option<Arc<KeptWindow>> {
        if !std::mem::take(&mut self.sent_is_prefix) {
            return self.kept_window.take();
        }
        let messages = std::mem::take(&mut self.messages);
        sent.map(|sent| {
            let window = messages.into_prefix(sent.len);
            debug_assert_eq!(Sent::of(&window), *sent, "a segment only adds messages");
            KeptWindow::new(sent, window)
        })
    }

    /// The text of a segment to deliver. `last` is the last non-empty text.
    pub(crate) fn delivered_text<'a>(&'a self, last: &'a str) -> &'a str {
        match self.answer.as_deref() {
            Some(text) if self.final_turn_rules => text,
            // A history before the rules sent the last non-empty text.
            Some(_) => last,
            None => "",
        }
    }

    pub(crate) fn report(&self, stop: AgentStop, tree: &Tree) -> AgentReport {
        AgentReport {
            stop,
            text: self.last_text.clone(),
            steps_used: self
                .step_base
                .saturating_add(self.steps)
                .saturating_add(self.delegated_steps),
            tool_calls: self.tool_calls.saturating_add(self.delegated_tool_calls),
            usage: self.usage,
            cost_usd_micros: self.cost_usd_micros,
            messages: without_system(&self.messages),
            followups: self.chain,
            followup_dropped: false,
            delegations: tree.records.clone(),
            flow_labels: tree.exercised.clone(),
            run_id: Some(self.run_id.clone()),
            workspace: self.workspace.as_ref().and_then(|mount| mount.head.clone()),
            error: None,
            resets: self.reset.count,
            answer_rejections: self.rejections.clone(),
            parked_until_ms: self.parked_until,
            reversibility: self.rev_total(tree).map(Box::new),
            // Only a run that passed the phase 3 patch holds a token, so
            // any other run lists nothing (issue #3048).
            open_undos: tree.registry.open_undos(&tree.unit),
        }
    }

    /// The reversibility counters of the run tree: the tree and the
    /// fan-out children under this run (issue #2998). `None` when the
    /// effective mode is `Off`.
    pub(crate) fn rev_total(&self, tree: &Tree) -> Option<RevCounters> {
        tree.mode.is_on().then(|| {
            let mut total = tree.rev;
            total.merge(&self.delegated_rev);
            total
        })
    }

    /// Add the reversibility counters of a child under this run. A child
    /// with no counters ran with the mode `Off`.
    pub(crate) const fn merge_rev(&mut self, child: Option<&RevCounters>) {
        if let Some(child) = child {
            self.delegated_rev.merge(child);
        }
    }

    /// Add the cost of a call or of a child run.
    pub(crate) const fn add_cost(&mut self, cost_usd_micros: u64) {
        self.cost_usd_micros = self.cost_usd_micros.saturating_add(cost_usd_micros);
    }

    /// The report of a run that failed with `error`. It keeps what the run
    /// spent before it failed (issue #2328).
    fn failure(&self, error: String, tree: &Tree) -> AgentReport {
        AgentReport {
            error: Some(error),
            ..self.report(AgentStop::Failed, tree)
        }
    }
}

/// The state that every agent of one run tree shares. Every field is rebuilt
/// from history on replay.
///
/// The tree runs one step at a time inside one workflow, so a plain value is
/// enough. No two children can read it at once.
pub(crate) struct Tree {
    /// The run id of the root agent. A child run id adds an ordinal to it.
    pub(crate) root: String,
    /// Tool rounds of the whole tree. Approval names use it, so they are
    /// unique in the tree. With no delegation, it equals the round count of
    /// the root run, so the names stay as before.
    pub(crate) rounds: u32,
    /// Delegations that started in the tree.
    pub(crate) delegations: u32,
    /// The flow labels of the task, and of every call in the tree that the
    /// decision let run.
    pub(crate) exercised: BTreeSet<String>,
    /// The flow rules that a person released by an approval in this tree.
    /// Another run or a remote peer never adds one, so a carried label can
    /// never stand in for an approval.
    pub(crate) released: Released,
    /// Each delegation, in the order it ended.
    pub(crate) records: Vec<DelegationRecord>,
    /// The sender side of durable peer messages (issue #2269).
    pub(crate) outbox: Outbox,
    /// The reversibility mode and vocab that the run, or the op, read at
    /// its start (issue #2997). Inline children share it. Each segment task
    /// carries the mode when it is not `Off`, so a child task takes it.
    pub(crate) mode: RevRun,
    /// The reversibility counters of this tree (issue #2998). Each run and
    /// each durable op starts them empty. Inline children count here. Each
    /// count is rebuilt from history on replay, and none is recorded.
    pub(crate) rev: RevCounters,
    /// The current unit of the tree under the pivot rule (issue #3002).
    /// Inline children share it, so each child call is a step of the parent
    /// unit. A run with the mode `Off` never reads it.
    pub(crate) unit: UnitState,
    /// The demotion of each tool that broke its bound, by the tool key of a
    /// waiver (issue #3005). The gate reads a demoted tool at the top cell.
    /// An `agent_loop` run starts it empty. A durable op starts it from the
    /// state, so it crosses units, ops and continue-as-new.
    pub(crate) demoted: BTreeMap<String, Demotion>,
    /// The cumulative violation count (issue #3005). A unit boundary keeps
    /// it. A durable op starts it from the state. It saturates.
    pub(crate) violations: u32,
    /// The pending state of each tool with an unresolved outcome, by tool
    /// name (issue #3024). Only a run under `Enforce` that passed the phase
    /// 2 patch adds to it, so any other run keeps it empty. Inline children
    /// share it. Each entry is rebuilt from history on replay.
    pub(crate) unresolved: Unresolveds,
    /// The shadow pending set of a `Shadow` run that passed the phase 2
    /// patch (issue #3028). It folds as the pending state of `Enforce`
    /// would, but it never gates a call, and no store keeps it. Each run
    /// and each durable op starts it empty. Only the counters read it.
    pub(crate) shadow_pending: Unresolveds,
    /// The compensation registry of the tree (issue #3041). Only a run that
    /// passed the phase 3 patch adds to it, so any other run keeps it empty.
    /// Inline children share it. It is rebuilt from history on replay.
    pub(crate) registry: Registry,
    /// The class that the capture of the call in flight gives pivot
    /// accounting (V23, issue #3052). [`run_tool`] sets it, and
    /// [`UnitStep::finish`] takes it. It is rebuilt from history on replay.
    pub(crate) accepted: Option<Reversibility>,
}

/// The sender side of durable peer messages (issue #2269).
#[derive(Debug, Clone, Default)]
pub(crate) struct Outbox {
    /// The sender id that a receiver dedupes on.
    pub(crate) from: String,
    /// The workflow id of this agent.
    pub(crate) self_id: String,
    /// The workflow ids that wait on the op of this agent. A send to one of
    /// them, or to this agent, is a deadlock.
    pub(crate) waiting: Vec<String>,
    /// The number of the last message to each receiver, by workflow id. Each
    /// receiver counts from 1, so it sees no gaps.
    pub(crate) sent: BTreeMap<String, u64>,
    /// The mesh of the sender (issue #2272).
    pub(crate) mesh: Option<String>,
}

impl Outbox {
    /// Take the number of the next message to `target`.
    fn next_seq(&mut self, target: &str) -> u64 {
        let last = self.sent.entry(target.to_owned()).or_default();
        *last = last.saturating_add(1);
        *last
    }
}

/// One agent of a run tree: its mandate, and the peers that its recorded
/// lookup found.
#[derive(Debug)]
pub(crate) struct Member {
    mandate: Mandate,
    peers: Vec<Peer>,
    /// Whether the `delegate` tool may show the `sample` argument. The patch
    /// gate decides it once per member, so a history from before the gate
    /// keeps the old tool schema in each model input.
    sample_schema: bool,
}

impl Member {
    /// A member with `mandate` and no peer.
    pub(crate) const fn bare(mandate: Mandate) -> Self {
        Self {
            mandate,
            peers: Vec::new(),
            sample_schema: false,
        }
    }

    /// This member under `mandate`, which is never wider. It keeps only the
    /// peers that `mandate` names.
    pub(crate) fn narrowed(&self, mandate: Mandate) -> Self {
        let peers = self
            .peers
            .iter()
            .filter(|peer| mandate.peers.contains(&peer.name))
            .cloned()
            .collect();
        Self {
            mandate,
            peers,
            sample_schema: self.sample_schema,
        }
    }

    pub(crate) const fn mandate(&self) -> &Mandate {
        &self.mandate
    }

    /// The `delegate` tool, when the agent has a peer to ask.
    fn delegate_tool(&self) -> Option<crate::message::ToolDefinition> {
        let cap = self
            .sample_schema
            .then(|| sample_cap(&self.mandate, &self.peers))
            .flatten();
        (!self.peers.is_empty()).then(|| delegate_definition(&self.peers, cap))
    }
}

/// One agent run: its task and its place in the tree.
#[derive(Clone, Copy)]
pub(crate) struct Run<'a> {
    pub(crate) task: &'a AgentTask,
    pub(crate) agent: Option<&'a Member>,
    /// The run is a segment of a durable agent. It takes interrupts and
    /// records which tool calls opt in to them (issue #2265).
    pub(crate) live: bool,
}

impl Run<'_> {
    /// The harness tools that the mandate permits. `None` means every tool.
    fn allowed_tools(&self) -> Option<BTreeSet<String>> {
        self.agent.and_then(|agent| agent.mandate.tools.clone())
    }

    /// The tools that the workflow runs itself. The model sees them with the
    /// harness tools.
    fn extra_tools(&self) -> Vec<ToolDefinition> {
        self.task
            .followups
            .map(|_| followup::definition())
            .into_iter()
            .chain(self.agent.and_then(Member::delegate_tool))
            .chain(
                (self.task.memory_in_state && self.task.memory_writable())
                    .then(MemoryTool::definition),
            )
            .chain(
                self.task
                    .context_reset
                    .as_ref()
                    .map(|setting| context_reset::definition(setting, self.task.request_cap())),
            )
            .chain(self.task.sweep.as_deref().map(sweep_tool::definition))
            .collect()
    }
}

/// Lets the model turns of `progress` carry `unattended` when the segment
/// is unattended and its history has the gate (issue #2929). Only an
/// unattended segment asks the gate, so an attended run records no marker.
/// An open gate stays open for the rest of the run.
fn gate_unattended(ctx: &WorkflowContext, progress: &mut Progress, unattended: bool) {
    if unattended && !progress.unattended_turns {
        progress.unattended_turns = ctx.patched(UNATTENDED_TURN_PATCH);
    }
}

/// The request for the next model turn over `messages`.
///
/// The loop sends it, and a tool round measures it before it runs a call.
/// One builder makes the loop and the round measure the same fields.
fn next_request(
    run: Run<'_>,
    progress: &Progress,
    tree: &Tree,
    extra_tools: &[ToolDefinition],
    messages: Vec<ChatMessage>,
) -> ModelTurnRequest {
    let task = run.task;
    ModelTurnRequest {
        run_id: progress.run_id.clone(),
        session_id: task.session_id.clone(),
        steps_used: progress.steps,
        max_steps: task.max_steps,
        usage: progress.usage,
        messages,
        max_output_tokens: task.max_output_tokens,
        read_only: task.read_only,
        unattended: task.unattended && progress.unattended_turns,
        memory_scope: task.memory_tool_scope(),
        extra_tools: extra_tools.to_vec(),
        tenant: task.tenant.clone(),
        agent: run.agent.map(|agent| agent.mandate.holder().to_owned()),
        allowed_tools: run.allowed_tools(),
        flow_labels: tree.exercised.clone(),
        flow_released: tree.released.clone(),
        interruptible: run.live,
        mesh: task.mesh.clone(),
        stream: task.stream,
        prefix: None,
        remember: false,
        model: task.model.clone(),
        tool_guidance: task.tool_guidance.clone(),
        skills: !task.skills.is_empty(),
        allowed_effects: task.allowed_effects.clone(),
        draw: task.draw.as_ref().map(|draw| draw.id),
        rev: rev_turn(run, tree.mode),
    }
}

/// The reversibility input of a model turn: `None` when the mode is `Off`,
/// so a run with no opt-in keeps its request bytes (issue #2999).
///
/// The task holds the waivers of its segment source. The turn sends those
/// that name a tool of the mandate of the run (issue #3001). A draw or a
/// probe is speculative. Under `Enforce` the activity then refuses each
/// call that the harness does not discard (V10, issue #3008).
fn rev_turn(run: Run<'_>, mode: RevRun) -> Option<RevTurn> {
    let task = run.task;
    mode.is_on().then(|| RevTurn {
        mode: mode.mode,
        vocab: mode.vocab,
        attended: task.attended,
        waivers: mandate_waivers(
            task.waivers.as_ref(),
            run.agent.and_then(|agent| agent.mandate.tools.as_ref()),
        ),
        speculative: speculative(task),
        compensation: mode.acts(),
    })
}

/// The source of a segment: a [`ReportSource::Followup`] when a follow-up
/// woke it, else the source of the run.
const fn segment_source(woken: bool, source: ReportSource) -> ReportSource {
    if woken {
        ReportSource::Followup
    } else {
        source
    }
}

/// The gate fields of one segment of `task`: `attended` and the waivers
/// (issue #3001).
///
/// An `Off` run keeps the defaults, so its task bytes do not change. A
/// follow-up segment is not attended, because no person is present when it
/// wakes. The waivers are those whose sources hold `source`. The workflow
/// reads no clock here. The activity decides expiry.
fn segment_gate(
    task: &AgentTask,
    mode: RevRun,
    woken: bool,
    source: ReportSource,
) -> (bool, Box<[Waiver]>) {
    if mode.is_on() {
        let waivers = segment_waivers(task.waivers.as_ref(), WaiverSource::from(source));
        (task.attended && !woken, waivers)
    } else {
        (false, Box::default())
    }
}

/// Whether the run of `task` is speculative: a draw or a probe. The
/// speculative rule then limits it to calls that it can discard (V10,
/// issue #3008).
const fn speculative(task: &AgentTask) -> bool {
    task.draw.is_some() || task.probe.is_some()
}

/// The agent loop.
///
/// It asks the model for a turn. A turn with no tool calls ends the segment.
/// For a turn with tool calls, the loop runs each call that the policy
/// allows. It waits for a decision on each call that the policy gates. It
/// answers all the calls in one tool message, then asks the model again.
///
/// A segment that completed with a booked follow-up waits on a durable timer.
/// Then a new segment starts in the same conversation with the follow-up
/// prompt. The report covers the whole run. Its text is the answer of the
/// last segment.
///
/// A task with a [`Mandate`] that names peers gets the `delegate` tool. A
/// delegation runs the peer inline, as a sub-agent. See
/// [`mesh`](crate::mesh).
///
/// The run ends under a named [`AgentStop`] when a bound is reached. A bound
/// is a normal end, not an error.
///
/// # Errors
///
/// Returns an error when an activity fails for good, for example on a
/// non-retryable provider failure, or when the mandate is not valid.
#[workflow]
pub async fn agent_loop(ctx: &WorkflowContext, task: AgentTask) -> Result<AgentReport, String> {
    drive(ctx, &task, ReportSource::Run)
        .await
        .map(|(report, _)| report)
}

/// Run every segment of `task`. Returns the last report and the number of
/// reports delivered.
///
/// `source` names the first segment in a delivered report. Each follow-up
/// segment is a [`ReportSource::Followup`].
pub(crate) async fn drive(
    ctx: &WorkflowContext,
    task: &AgentTask,
    source: ReportSource,
) -> Result<(AgentReport, u32), String> {
    // A draw with a root has the run id `{root}:s{n}` (issue #2440).
    let draw_run_id = task.draw.as_ref().map(Draw::run_id).transpose()?;
    let run_id = match (draw_run_id.flatten(), task.run_id_source) {
        (Some(draw), _) => draw,
        (None, RunIdSource::ExecutionId) => ctx.execution_id().to_string(),
        // A run recorded before the change keeps its recorded run id.
        (None, RunIdSource::WorkflowId) => ctx.workflow_id().to_owned(),
    };
    // A system message inside the history is dropped. Only `task.system`
    // reaches the model as the system prompt.
    let mut progress = Progress::new(run_id, without_system(&task.history));
    progress.workspace.clone_from(&task.workspace);
    // Gate the final-turn rules. A run recorded before them replays as it ran.
    progress.final_turn_rules = ctx.patched(FINAL_TURN_PATCH);
    // A task recorded before the delta form has no flag, so it asks no gate.
    progress.delta = task.transcript_delta && ctx.patched(TRANSCRIPT_DELTA_PATCH);
    // A mesh budget sums the ledger rows of every run of the mesh, child
    // runs included. The upsert appends no event.
    if let Some(mesh) = &task.mesh
        && let Err(err) =
            ctx.upsert_search_attrs([(MESH_ATTR.to_owned(), Some(serde_json::json!(mesh)))])
    {
        tracing::warn!(error = %err, "the mesh search attribute was not set");
    }
    let mut tree = root_tree(ctx, task, &progress.run_id, root_mode(ctx, task)?);
    let result = Box::pin(drive_tree(ctx, task, source, &mut progress, &mut tree)).await;
    // The tree ends at each exit, an error included (issue #3009). Each
    // fan-out child emits its own tree.
    metrics::emit(ctx, tree.mode.mode, &tree.rev);
    result
}

/// Run every segment of `task` in `tree`, as [`drive`] describes.
async fn drive_tree(
    ctx: &WorkflowContext,
    task: &AgentTask,
    source: ReportSource,
    progress: &mut Progress,
    tree: &mut Tree,
) -> Result<(AgentReport, u32), String> {
    let agent = root_member(ctx, task).await?;
    if let Some(failed) = Box::pin(admit_check(ctx, task, progress, tree)).await? {
        return Ok((failed, 0));
    }
    let mut input = task.input.as_str();
    let mut delivered = 0_u32;
    loop {
        // No person is present when a follow-up wakes. It stays read-only
        // unless the app opts in.
        let woken = progress.chain > 0;
        let read_only = task.read_only
            || task
                .mandate
                .as_ref()
                .is_some_and(|mandate| mandate.read_only)
            || (woken
                && !task
                    .followups
                    .is_some_and(|settings| settings.allow_actions));
        let segment_source = segment_source(woken, source);
        let (attended, waivers) = segment_gate(task, tree.mode, woken, segment_source);
        let segment = AgentTask {
            read_only,
            unattended: task.unattended || woken,
            history: Vec::new(),
            reversibility: tree.mode.task_value(),
            attended,
            waivers,
            ..task.clone()
        };
        let run = Run {
            task: &segment,
            agent: agent.as_ref(),
            live: false,
        };
        let stop = match boxed_run_segment(ctx, run, progress, tree, input).await {
            Ok(stop) => stop,
            Err(error) if task.report_failure => {
                return Ok((progress.failure(error, tree), delivered));
            }
            Err(error) => return Err(error),
        };
        // A probe end and a fork end compensate each open token of the tree,
        // newest first (issue #3041). A cancel never reaches this point, so a
        // cancel alone compensates nothing. Only `Enforce` compensates (issue
        // #3052).
        let ends = stop != AgentStop::Completed || progress.followup.is_none();
        if ends && speculative(task) && tree.mode.acts() {
            end_compensation(ctx, tree, progress, UndoWaits::of(run)).await?;
        }
        // A `NotLanded` of an unfenced token reads its target again before
        // the run ends (issue #3042). A run with no such status waits on no
        // timer, so it records nothing new.
        if ends {
            end_readbacks(ctx, tree, &progress.run_id).await?;
        }
        let mut report = progress.report(stop, tree);
        // A probe sends no report (issue #2378). Its answer is for the
        // operator, not for a person.
        if task.deliver && task.probe.is_none() {
            let source = segment_source;
            let answer = progress.delivered_text(&report.text);
            if let Some(text) = report_text(source, stop, answer) {
                let sent = Report {
                    source,
                    run_id: RunId::new(progress.run_id.clone()),
                    segment: progress.chain,
                    session_id: task.session_id.clone(),
                    text,
                    stop,
                };
                if deliver(ctx, sent).await? {
                    delivered = delivered.saturating_add(1);
                }
            }
        }
        // A follow-up runs only after a segment that completed.
        let next = match progress.followup.take() {
            Some(next) if stop == AgentStop::Completed => next,
            dropped => {
                report.followup_dropped = dropped.is_some();
                return Ok((report, delivered));
            }
        };
        // The booked segment starts now, so no undo can take the booking
        // back (issue #3044).
        tree.registry.expire_followups();
        ctx.timer(
            &format!("agent_followup:{}", progress.chain),
            next.delay_secs,
        )
        .await
        .map_err(|e| e.to_string())?;
        progress.chain = progress.chain.saturating_add(1);
        progress.step_base = progress.step_base.saturating_add(progress.steps);
        progress.steps = 0;
        let sent = progress.sent.clone();
        progress.kept_window = progress.take_kept_window(sent.as_ref());
        progress.messages = report.messages.into();
        progress.last_text.clear();
        progress.answer = None;
        input = followup::WAKE_MESSAGE;
    }
}

/// The reversibility ceiling of the harness of this worker, or `Off`
/// without a harness. Only the mode side effect calls it, so replay never
/// reads it.
pub(crate) fn rev_ceiling(ctx: &WorkflowContext) -> RevMode {
    ctx.state::<AgentHarness>()
        .map_or(RevMode::Off, AgentHarness::rev_ceiling)
}

/// Read the reversibility mode at the start of an `agent_loop` run (issue
/// #2997).
///
/// A fan-out child and a draw take the mode of their parent as the opt-in.
/// They ask no value patch, so they use vocab 1. A root asks the value
/// patches after the mode.
fn root_mode(ctx: &WorkflowContext, task: &AgentTask) -> Result<RevRun, String> {
    let child = task.draw.is_some() || task.mandate.as_ref().is_some_and(|m| m.depth() > 0);
    read_mode(ctx, task.reversibility, || rev_ceiling(ctx), child)
}

/// The tree of an `agent_loop` run: its root, the labels of the task and
/// the mode that the run read. It opens the first unit of the run.
fn root_tree(ctx: &WorkflowContext, task: &AgentTask, run_id: &str, mode: RevRun) -> Tree {
    // The run opens one unit at its start (hub section 1.5).
    let mut rev = RevCounters::default();
    rev.add_start(mode.mode);
    let unit = UnitState::first(mode, &mut rev);
    Tree {
        root: run_id.to_owned(),
        rounds: 0,
        delegations: 0,
        exercised: task
            .flow_labels
            .iter()
            .chain(task.mandate.iter().flat_map(|mandate| &mandate.flow_labels))
            .cloned()
            .collect(),
        released: Released::new(),
        records: Vec::new(),
        outbox: Outbox {
            from: run_id.to_owned(),
            self_id: ctx.workflow_id().to_owned(),
            waiting: task.waiting.clone(),
            sent: BTreeMap::new(),
            mesh: None,
        },
        mode,
        rev,
        unit,
        demoted: BTreeMap::new(),
        violations: 0,
        unresolved: Unresolveds::new(),
        shadow_pending: Unresolveds::new(),
        registry: Registry::default(),
        accepted: None,
    }
}

/// Read the peers that `mandate` names, through one recorded activity.
///
/// A mandate with no peers needs no lookup, so it records nothing.
pub(crate) async fn discover(ctx: &WorkflowContext, mandate: &Mandate) -> Result<Member, String> {
    let peers = if mandate.peers.is_empty() {
        Vec::new()
    } else {
        let names: Vec<String> = mandate.peers.iter().cloned().collect();
        ctx.execute_activity(&agent_discover_peers_info(), names)
            .await
            .map_err(|e| e.to_string())?
    };
    let mut member = Member {
        mandate: mandate.clone(),
        peers,
        sample_schema: false,
    };
    // The gate runs only for a member that can offer a strategy, so each
    // other run records no marker.
    if sample_cap(&member.mandate, &member.peers).is_some() {
        member.sample_schema = ctx.patched(DELEGATE_SAMPLE_SCHEMA_PATCH);
    }
    Ok(member)
}

/// Send one report.
///
/// A failed send never fails the run: the failure is recorded, so replay
/// gives the same answer. Returns `true` when the delivery took the report.
///
/// # Errors
///
/// Returns an engine error that is not a failed send, such as a cancel.
pub(crate) async fn deliver(ctx: &WorkflowContext, report: Report) -> Result<bool, String> {
    tolerate(ctx.execute_activity(&agent_deliver_info(), report).await)
}

/// Send the notice of one parked call.
///
/// A failed notice never fails the run and never releases the call. A failed
/// or timed-out send is recorded, so replay gives the same answer. An input
/// over the cap records nothing, so [`notice_fits`] records the check first.
///
/// # Errors
///
/// Returns an engine error that is not a failed send, such as a cancel.
async fn notify(ctx: &WorkflowContext, call: ParkedCall) -> Result<bool, String> {
    tolerate(
        ctx.execute_activity(&agent_approval_notice_info(), call)
            .await,
    )
}

/// Read the result of one send. A failed send is `false`. Any other engine
/// error goes on.
fn tolerate(sent: HarvestResult<()>) -> Result<bool, String> {
    match sent {
        Ok(()) => Ok(true),
        Err(
            HarvestError::ActivityFailed { .. }
            | HarvestError::Timeout { .. }
            | HarvestError::PayloadTooLarge { .. },
        ) => Ok(false),
        Err(other) => Err(other.to_string()),
    }
}

/// Build the window of a new segment: the system prompt, the earlier
/// messages and the input.
///
/// A new segment can rebuild the window, so this checks that the last sent
/// window is still its prefix (issue #2264).
async fn open_segment(
    ctx: &WorkflowContext,
    task: &AgentTask,
    progress: &mut Progress,
    input: &str,
) -> Result<BTreeSet<String>, String> {
    gate_unattended(ctx, progress, task.unattended);
    let (system, labels) = system_prompt(ctx, task).await?;
    let mut messages = Window::with_capacity(progress.messages.len() + 2);
    if let Some(system) = system {
        messages.push(ChatMessage::text(ChatRole::System, system));
    }
    messages.append(std::mem::take(&mut progress.messages));
    if task.context_reset.is_some() && input == followup::WAKE_MESSAGE {
        progress.reset.woken_by = booking(&messages);
    }
    // A beam step continues its history, which holds the user message.
    if !task.beam_step {
        messages.push(ChatMessage::text(ChatRole::User, input));
    }
    if progress.reset.restore
        && let Some(notes) = &progress.reset.notes
    {
        messages.extend(context_reset::restored(&notes.text));
    }
    progress.messages = messages;
    progress.steers.clear();
    // A save turn that ended its segment has no reset to run.
    progress.reset.pending = false;
    progress.reset.kept = None;
    if progress.sent.as_ref().is_some_and(|sent| {
        !sent.is_prefix_of_with(progress.kept_window.as_deref(), &progress.messages)
    }) {
        progress.sent = None;
    }
    progress.sent_is_prefix = true;
    Ok(labels)
}

/// Check the model of `run` against its mandate (issue #2271).
///
/// A delegation checks the model of its peer. This check covers a root task
/// and a durable agent.
fn check_model(run: Run<'_>) -> Result<(), String> {
    let model = run.task.model.as_deref();
    match run.agent {
        Some(agent) if !agent.mandate.allows_model(model) => Err(format!(
            "the mandate of {:?} forbids the model {:?}",
            agent.mandate.holder(),
            model.unwrap_or(crate::DEFAULT_MODEL)
        )),
        _ => Ok(()),
    }
}

/// Run one segment: model turns and tool rounds until the model answers or a
/// bound ends it. Returns why the segment ended.
pub(crate) async fn run_segment(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    tree: &mut Tree,
    input: &str,
) -> Result<AgentStop, String> {
    let task = run.task;
    check_model(run)?;
    // The run read the memory entries, so it takes their labels.
    let read = open_segment(ctx, task, progress, input).await?;
    tree.exercised.extend(read);
    let extra_tools = run.extra_tools();

    loop {
        // A durable agent takes an interrupt and each steer before a turn.
        if run.live {
            if take_interrupt(ctx)? {
                progress.interrupted = true;
                return Ok(AgentStop::Interrupted);
            }
            if let Some(book) = progress.steer.as_mut() {
                let steers = take_steers(ctx, book, task.principal.as_ref())?;
                progress.messages.extend(steers.iter().cloned());
                progress.steers.extend(steers);
            }
        }
        // The note of a live undo reaches the model in this turn (issue #3041).
        // An interrupt can end its connect wait (issue #3050).
        let interrupted = progress.interrupted;
        add_undo_note(ctx, UndoWaits::of(run), progress, tree).await?;
        if progress.interrupted && !interrupted {
            return Ok(AgentStop::Interrupted);
        }
        // A delegation adds the child usage after a turn. A tree over its cap
        // makes no further call. A run with no delegation never starts a turn
        // over its cap, so this check changes nothing for it.
        if task
            .max_total_tokens
            .is_some_and(|max| progress.usage.total() > max)
        {
            return Ok(AgentStop::TokensExhausted);
        }
        let cap = task.request_cap();
        let (request, len) = sized_request(run, progress, tree, &extra_tools, input);
        // A request the engine would refuse is not sent. The refusal is not
        // retryable, so it would fail the run after earlier work was paid for.
        //
        // A task recorded before the whole-request budget read a zero cap as a
        // limit of zero bytes. Its run ended here, so a replay must end here.
        let legacy_zero_cap = cap == 0 && !task.whole_request_budget;
        if legacy_zero_cap || (cap > 0 && len > cap) {
            return Ok(AgentStop::TranscriptFull);
        }
        let turn: ModelTurn = match send_turn(ctx, run.live, progress, request).await {
            Ok(Some(turn)) => turn,
            Ok(None) => {
                progress.interrupted = true;
                return Ok(AgentStop::Interrupted);
            }
            // A spent mesh budget parks a durable agent until the period
            // ends (issue #2272).
            Err(error) if error.activity_error_type() == Some(MESH_BUDGET_EXCEEDED) => {
                progress.parked_until = mesh_refusal_until(&error);
                return Ok(AgentStop::BudgetExceeded);
            }
            // A spent LLM budget is a bound, so the run ends normally.
            Err(error) if LlmBudgetExceeded::is_refusal(&error) => {
                return Ok(AgentStop::BudgetExceeded);
            }
            Err(error) => return Err(error.to_string()),
        };

        progress.usage = progress.usage.saturating_add(turn.usage);
        progress.add_cost(turn.cost_usd_micros.unwrap_or(0));
        // A run with an answer check publishes a final answer only after the
        // check (issue #2442). A run with no check publishes each turn here.
        if progress.check.is_none() || !turn.calls().is_empty() {
            publish_turn_text(ctx, run, progress, &turn)?;
        }
        // The activity drops a reply that does not fit the result cap. The
        // turn then holds no text and no calls, so the segment ends here.
        if turn.oversized {
            return Ok(AgentStop::ReplyTooLarge);
        }
        let over_budget = task
            .max_total_tokens
            .is_some_and(|max| progress.usage.total() > max);
        let calls = turn.calls();

        if calls.is_empty() {
            match Box::pin(answer_turn(ctx, run, progress, &turn, over_budget)).await? {
                Some(stop) => return Ok(stop),
                None => continue,
            }
        }
        // A turn with calls that ends here is NOT added to the transcript. A
        // tool call with no result would make the transcript invalid for the
        // next run that continues it.
        //
        // A turn cut at the output cap can hold a partial call. It never runs.
        if turn.stop == StopReason::MaxTokens {
            return Ok(AgentStop::OutputCapped);
        }
        if over_budget {
            return Ok(AgentStop::TokensExhausted);
        }
        if progress.steps >= task.max_steps {
            return Ok(AgentStop::StepsExhausted);
        }

        let slot = Slot::round(progress.steps, tree.rounds);
        progress.steps = progress.steps.saturating_add(1);
        tree.rounds = tree.rounds.saturating_add(1);
        let narration = progress.last_text.clone();
        progress.push_assistant(&turn);

        match Box::pin(run_round(ctx, run, progress, tree, slot, &turn, calls)).await? {
            // A beam step ends after its first tool round.
            RoundEnd::Continue if task.beam_step => return Ok(AgentStop::StepEnded),
            RoundEnd::Continue => {}
            RoundEnd::Full { stopped } => {
                if !full_round_goes_on(ctx, run, progress, tree, input, stopped, narration) {
                    return Ok(AgentStop::TranscriptFull);
                }
            }
            RoundEnd::Loop => return Ok(AgentStop::LoopDetected),
            RoundEnd::Interrupted => {
                // The text of the turn can claim work that never ran.
                progress.last_text = narration;
                return Ok(AgentStop::Interrupted);
            }
        }
    }
}

/// [`run_segment`] on the heap.
///
/// It makes its future in its own frame, as [`autumn_harvest::frame`]
/// explains (issue #2752). The future names a lifetime and holds `&mut`
/// borrows, so a closure future would be a harvest-verify boundary.
#[inline(never)]
pub(crate) fn boxed_run_segment<'a>(
    ctx: &'a WorkflowContext,
    run: Run<'a>,
    progress: &'a mut Progress,
    tree: &'a mut Tree,
    input: &'a str,
) -> Pin<Box<impl Future<Output = Result<AgentStop, String>> + 'a>> {
    Box::pin(run_segment(ctx, run, progress, tree, input))
}

/// Read the policy of the answer check of `task` and admit the check
/// (issue #2442). It runs before the first model call.
///
/// Returns the failed report of a refused check under `report_failure`.
///
/// # Errors
///
/// Returns the refusal, or the error of the policy read.
async fn admit_check(
    ctx: &WorkflowContext,
    task: &AgentTask,
    progress: &mut Progress,
    tree: &Tree,
) -> Result<Option<AgentReport>, String> {
    match answer_check::admit(ctx, task).await {
        Ok(check) => {
            progress.check = check;
            Ok(None)
        }
        Err(error) if task.report_failure => Ok(Some(progress.failure(error, tree))),
        Err(error) => Err(error),
    }
}

/// End the segment on `turn`, a turn with no calls, and return its stop.
///
/// `None` asks the model again. That is the reply to a save turn (issue
/// #2453), or an answer that the check rejected within its cap (issue
/// #2442). Only an answer that completes is checked.
///
/// With a check, the loop publishes the durable text of the turn here. A
/// rejected or unchecked answer then never reaches the durable stream.
async fn answer_turn(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    turn: &ModelTurn,
    over_budget: bool,
) -> Result<Option<AgentStop>, String> {
    let checked = progress.check.is_some();
    if save_reply(progress, turn, over_budget) {
        if checked {
            publish_turn_text(ctx, run, progress, turn)?;
        }
        return Ok(None);
    }
    let narration = progress.last_text.clone();
    progress.push_assistant(turn);
    let answer = turn.text();
    let stop = answer_stop(turn, over_budget);
    if stop != AgentStop::Completed {
        if checked {
            publish_turn_text(ctx, run, progress, turn)?;
        }
        progress.answer = Some(answer);
        return Ok(Some(stop));
    }
    match answer_check::check(ctx, run.task, progress, &answer).await? {
        Checked::Passed => {
            if checked {
                publish_turn_text(ctx, run, progress, turn)?;
            }
            progress.answer = Some(answer);
            Ok(Some(stop))
        }
        // The report keeps the last answer. No answer is delivered.
        Checked::Stop(AgentStop::AnswerRejected) => Ok(Some(AgentStop::AnswerRejected)),
        // A rejected or unchecked answer is not the text of the report.
        Checked::Retry => {
            progress.last_text = narration;
            Ok(None)
        }
        Checked::Stop(stop) => {
            progress.last_text = narration;
            Ok(Some(stop))
        }
    }
}

/// How a segment ends on `turn`, a turn with no calls.
fn answer_stop(turn: &ModelTurn, over_budget: bool) -> AgentStop {
    if over_budget {
        AgentStop::TokensExhausted
    } else if turn.stop == StopReason::MaxTokens {
        AgentStop::OutputCapped
    } else {
        AgentStop::Completed
    }
}

/// Whether a turn with no calls is the text reply to a save turn (issue
/// #2453). Such a reply has not ended the task. The reset drops it and runs
/// before the next request. A bound that ends the run still ends it.
fn save_reply(progress: &Progress, turn: &ModelTurn, over_budget: bool) -> bool {
    progress.reset.pending && !over_budget && turn.stop != StopReason::MaxTokens
}

/// Whether a segment goes on after a tool round over the cap.
///
/// The reset of a save round runs next, with the notes it has. Any other
/// round goes on only when [`reset_on_full_round`] resets it. A round that
/// the loop guard or an interrupt also stopped never goes on, so the stop
/// holds. A save round before that rule went on, so the gate keeps that
/// history (issue #2461).
///
/// Not every call ran, so the text of the turn is no answer. It can claim
/// work that never ran. So `narration`, the text before the turn, comes back
/// unless the save round goes on.
fn full_round_goes_on(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    tree: &Tree,
    input: &str,
    stopped: bool,
    narration: String,
) -> bool {
    let save_round = progress.reset.pending;
    if save_round && !(stopped && ctx.patched(RESET_ON_FULL_PATCH)) {
        return true;
    }
    progress.last_text = narration;
    !save_round && !stopped && reset_on_full_round(ctx, run, progress, tree, input)
}

/// Whether a tool round over the cap resets, and does not end the run
/// (issue #2461).
///
/// The reset keeps the round with its answers. A call that ran shows its
/// result or `DROPPED_FULL`, and a call that did not run shows
/// `NOT_RUN_FULL`. So the model does not run a call with an effect again.
///
/// The round resets when a reset is left and the window after the reset,
/// with the notes of that time, falls under the threshold. Then the next
/// request takes the reset, with a save turn first when one fits. The check
/// reads only recorded data, so replay takes the same branch.
fn reset_on_full_round(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    tree: &Tree,
    input: &str,
) -> bool {
    let Some(setting) = run.task.context_reset else {
        return false;
    };
    // The round pushed its assistant turn, then its tool message.
    let [.., call, answers] = &*progress.messages else {
        return false;
    };
    progress.reset.kept = Some([call.clone(), answers.clone()]);
    let after = reset_window(run.task, progress, input);
    let after_len = json_len(&next_request(
        run,
        progress,
        tree,
        &run.extra_tools(),
        after,
    ));
    let resets = full_round_resets(
        progress.reset.count,
        setting.max_resets,
        after_len,
        run.task.request_cap(),
        setting.reset_at_percent,
    ) && ctx.patched(RESET_ON_FULL_PATCH);
    if !resets {
        progress.reset.kept = None;
    }
    resets
}

/// The next request and its size, after a context reset when one is due
/// (issue #2453).
///
/// A reset reads only the recorded window, the cap and the reset count, so
/// replay takes the same reset.
fn sized_request(
    run: Run<'_>,
    progress: &mut Progress,
    tree: &Tree,
    extra_tools: &[ToolDefinition],
    input: &str,
) -> (ModelTurnRequest, u64) {
    let (request, len) = measured_request(run, progress, tree, extra_tools);
    if run.task.context_reset.is_none() {
        return (request, len);
    }
    match plan_reset(run, progress, tree, extra_tools, input, len) {
        Some(window) => {
            progress.messages = window.into();
            measured_request(run, progress, tree, extra_tools)
        }
        None => (request, len),
    }
}

/// The next request with an empty message list, and the size that it has with
/// the window. [`send_turn`] adds the messages that the turn sends.
///
/// The window holds the size of its messages. So this encodes the other
/// fields of the request only, and the size equals [`json_len`] of the
/// request. A recorded run near the cap then replays the same stop.
fn measured_request(
    run: Run<'_>,
    progress: &Progress,
    tree: &Tree,
    extra_tools: &[ToolDefinition],
) -> (ModelTurnRequest, u64) {
    let request = next_request(run, progress, tree, extra_tools, Vec::new());
    let len = request_len(json_len(&request), progress.messages.json_len());
    debug_assert_eq!(
        len,
        json_len(&ModelTurnRequest {
            messages: progress.messages.to_vec(),
            ..request.clone()
        }),
        "the size of the whole request"
    );
    (request, len)
}

/// Plan the context reset before one request of `len` bytes (issue
/// #2453). Returns the new window, or `None` to send the window as it is.
///
/// A due reset first asks for a save turn. The loop sends the window with a
/// fixed notice, and only `save_progress` runs in that round. The model so
/// reads each result before the reset drops it. The reset runs before the
/// next request.
///
/// The save turn needs room under the cap for the notice and the notes.
/// Without room, the reset runs at once. A reset whose window, with the
/// notes of that time, still reaches the threshold frees no room. So it does
/// not run, because it would only spend the next reset.
///
/// A round over the cap that kept its answers makes the reset due at once
/// (issue #2461). [`reset_on_full_round`] already checked its room.
fn plan_reset(
    run: Run<'_>,
    progress: &mut Progress,
    tree: &Tree,
    extra_tools: &[ToolDefinition],
    input: &str,
    len: u64,
) -> Option<Vec<ChatMessage>> {
    let setting = run.task.context_reset?;
    let cap = run.task.request_cap();
    if std::mem::take(&mut progress.reset.pending) {
        return Some(reset_now(run.task, progress, input));
    }
    if progress.reset.kept.is_none() {
        if !reset_due(
            progress.reset.count,
            setting.max_resets,
            len,
            cap,
            setting.reset_at_percent,
        ) {
            return None;
        }
        let after = reset_window(run.task, progress, input);
        let after_len = json_len(&next_request(run, progress, tree, extra_tools, after));
        if reaches_percent(after_len, cap, setting.reset_at_percent) {
            return None;
        }
    }
    let mut noticed = progress.messages.to_vec();
    noticed.push(ChatMessage::text(
        ChatRole::User,
        context_reset::RESET_NOTICE,
    ));
    let noticed_len = json_len(&next_request(
        run,
        progress,
        tree,
        extra_tools,
        noticed.clone(),
    ));
    if noticed_len.saturating_add(setting.notes_bound(cap).unwrap_or(0)) > cap {
        return Some(reset_now(run.task, progress, input));
    }
    progress.reset.pending = true;
    Some(noticed)
}

/// Count one reset and return its window. The window does not start with
/// the last sent window, so the next turn goes in full.
fn reset_now(task: &AgentTask, progress: &mut Progress, input: &str) -> Vec<ChatMessage> {
    progress.reset.count = progress.reset.count.saturating_add(1);
    progress.sent = None;
    progress.kept_window = None;
    let window = reset_window(task, progress, input);
    // A later reset drops the kept round like any other turn.
    progress.reset.kept = None;
    window
}

/// The window after a reset (issue #2453).
///
/// It holds the system prompt and the task. In a segment that a follow-up
/// woke, the booking that woke it follows. The wake message points at that
/// booking, so the wake message comes next. The booking that this segment
/// made follows that. A kept round over the cap follows (issue #2461). Then
/// the notes follow, and last the steers.
///
/// The kept round can hold the booking of the segment. Then the booking
/// shows only in the round, so no call id comes twice.
fn reset_window(task: &AgentTask, progress: &Progress, input: &str) -> Vec<ChatMessage> {
    let messages = &progress.messages;
    let mut window = Vec::with_capacity(10 + progress.steers.len());
    window.extend(
        messages
            .first()
            .filter(|message| message.role == ChatRole::System)
            .cloned(),
    );
    window.push(ChatMessage::text(ChatRole::User, task.input.clone()));
    // The segment starts at its last input message.
    let start = messages
        .iter()
        .rposition(|message| {
            message.role == ChatRole::User
                && message.content == [ContentPart::Text(input.to_owned())]
        })
        .unwrap_or(0);
    if input == followup::WAKE_MESSAGE {
        window.extend(progress.reset.woken_by.iter().flatten().cloned());
    }
    if input != task.input {
        window.push(ChatMessage::text(ChatRole::User, input));
    }
    let kept = progress.reset.kept.as_ref();
    if progress.followup.is_some() {
        let own = booking(&messages[start..])
            .filter(|[call, _]| !kept.is_some_and(|[round, _]| holds_calls_of(round, call)));
        window.extend(own.into_iter().flatten());
    }
    window.extend(kept.into_iter().flatten().cloned());
    if let Some(notes) = &progress.reset.notes {
        window.extend(context_reset::restored(&notes.text));
    }
    window.extend(progress.steers.iter().cloned());
    window
}

/// The last `schedule_followup` call of `messages` that booked a follow-up,
/// alone in its message, and its result. A refused call books nothing, so
/// it does not count.
fn booking(messages: &[ChatMessage]) -> Option<[ChatMessage; 2]> {
    let calls = messages.iter().rev().flat_map(|message| {
        message
            .content
            .iter()
            .rev()
            .filter(move |_| message.role == ChatRole::Assistant)
    });
    let (call, result) = calls
        .filter_map(|part| match part {
            ContentPart::ToolCall { id, name, .. } if name == FOLLOWUP_TOOL => {
                result_of(messages, id).map(|result| (part, result))
            }
            _ => None,
        })
        .find(|(_, result)| booked(result))?;
    Some([
        ChatMessage {
            role: ChatRole::Assistant,
            content: vec![call.clone()],
        },
        ChatMessage {
            role: ChatRole::Tool,
            content: vec![result.clone()],
        },
    ])
}

/// Whether `message` holds every call part of `calls`.
fn holds_calls_of(message: &ChatMessage, calls: &ChatMessage) -> bool {
    calls
        .content
        .iter()
        .all(|part| message.content.contains(part))
}

/// The result part of the call `id` in `messages`.
fn result_of<'a>(messages: &'a [ChatMessage], id: &str) -> Option<&'a ContentPart> {
    messages.iter().find_map(|message| {
        message.content.iter().find(
            |part| matches!(part, ContentPart::ToolResult { tool_call_id, .. } if tool_call_id == id),
        )
    })
}

/// Whether a `schedule_followup` result booked a follow-up. The loop guard
/// can add a note after the JSON, so only the first value counts.
fn booked(result: &ContentPart) -> bool {
    let ContentPart::ToolResult { content, .. } = result else {
        return false;
    };
    serde_json::Deserializer::from_str(content)
        .into_iter::<serde_json::Value>()
        .next()
        .and_then(Result::ok)
        .is_some_and(|value| value["scheduled"] == true)
}

/// One model turn. A durable agent races it against an interrupt.
///
/// Returns `None` when an interrupt won. The race cancels the turn and
/// records the winner, so replay takes the same branch.
async fn model_turn(
    ctx: &WorkflowContext,
    live: bool,
    request: ModelTurnRequest,
) -> HarvestResult<Option<ModelTurn>> {
    if !live {
        return ctx
            .execute_activity(&agent_model_turn_info(), request)
            .await
            .map(Some);
    }
    let winner = ctx
        .race()
        .activity(&agent_model_turn_info(), request)
        .signal(INTERRUPT_SIGNAL)
        .run()
        .await?;
    if winner.index == 0 {
        winner.decode().map(Some)
    } else {
        Ok(None)
    }
}

/// [`model_turn`] on the heap. See [`boxed_run_segment`].
#[inline(never)]
fn boxed_model_turn(
    ctx: &WorkflowContext,
    live: bool,
    request: ModelTurnRequest,
) -> Pin<Box<impl Future<Output = HarvestResult<Option<ModelTurn>>> + '_>> {
    Box::pin(model_turn(ctx, live, request))
}

/// Send one model turn: as a delta on the last window when the run allows
/// it, else in the full form (issue #2264).
///
/// `request` has an empty message list. This adds the messages that the turn
/// sends, so a delta copies no old message.
///
/// A delta whose prefix the store does not hold fails before any model
/// call. The turn then goes again in the full form. Both outcomes are
/// recorded, so replay takes the same path.
async fn send_turn(
    ctx: &WorkflowContext,
    live: bool,
    progress: &mut Progress,
    mut request: ModelTurnRequest,
) -> HarvestResult<Option<ModelTurn>> {
    if !progress.delta {
        request.messages = progress.messages.to_vec();
        return boxed_model_turn(ctx, live, request).await;
    }
    request.remember = true;
    if let Some(sent) = progress
        .sent
        .clone()
        .filter(|sent| sent.len <= progress.messages.len())
    {
        let delta = ModelTurnRequest {
            prefix: Some(PrefixRef {
                digest: sent.digest.clone(),
                len: u32::try_from(sent.len).unwrap_or(u32::MAX),
            }),
            messages: progress.messages[sent.len..].to_vec(),
            ..request.clone()
        };
        match boxed_model_turn(ctx, live, delta).await {
            Err(error) if error.activity_error_type() == Some(PREFIX_MISSING) => {}
            other => {
                if matches!(other, Ok(Some(_))) {
                    progress.sent = Some(sent.after(&progress.messages));
                }
                return other;
            }
        }
    }
    let sent = Sent::of(&progress.messages);
    request.messages = progress.messages.to_vec();
    let turn = boxed_model_turn(ctx, live, request).await;
    if matches!(turn, Ok(Some(_))) {
        progress.sent = Some(sent);
    }
    turn
}

/// Publish the text of a finished turn to the durable stream (issue #2268).
///
/// A reader that reconnects gets each whole answer once. The call claims its
/// offset on replay too, so a replay publishes nothing twice.
fn publish_turn_text(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &Progress,
    turn: &ModelTurn,
) -> Result<(), String> {
    let text = turn.text();
    if !run.task.stream || text.is_empty() {
        return Ok(());
    }
    let record = crate::live::TurnText {
        kind: "turn".to_owned(),
        run_id: progress.run_id.clone(),
        step: progress.steps,
        agent: run.agent.map(|agent| agent.mandate.holder().to_owned()),
        text,
    };
    ctx.publish_durable_progress(record)
        .map_err(|err| err.to_string())
}

/// The period end of a mesh budget refusal, from its recorded details.
fn mesh_refusal_until(error: &HarvestError) -> Option<i64> {
    match error {
        HarvestError::ActivityFailed {
            details: Some(details),
            ..
        } => serde_json::from_value::<MeshBudgetExceeded>(details.clone())
            .ok()
            .map(|refusal| refusal.until_ms),
        _ => None,
    }
}

/// Take one waiting interrupt. Returns `true` when one was waiting.
fn take_interrupt(ctx: &WorkflowContext) -> Result<bool, String> {
    Ok(ctx
        .try_wait_for_signal(INTERRUPT_SIGNAL)
        .map_err(|err| err.to_string())?
        .is_some())
}

/// Take each waiting steer as a user message for the transcript.
///
/// A steer whose op already ran is a no-op. A payload that does not decode
/// is dropped: it carries no message id to keep.
///
/// A steer of another end user than `principal` stays out of the segment
/// (issue #2954). Its op then runs on its own, under its own principal.
fn take_steers(
    ctx: &WorkflowContext,
    book: &mut SteerBook,
    principal: Option<&crate::Principal>,
) -> Result<Vec<ChatMessage>, String> {
    let mut messages = Vec::new();
    for raw in ctx
        .drain_signals_raw(STEER_SIGNAL)
        .map_err(|err| err.to_string())?
    {
        let Ok(steer) = serde_json::from_value::<Steer>(raw) else {
            continue;
        };
        if SteerBook::take(&mut book.ran, &steer.message_id) {
            continue;
        }
        if steer.principal.as_ref() != principal {
            continue;
        }
        messages.push(ChatMessage::text(ChatRole::User, steer.text));
        SteerBook::note(&mut book.steered, steer.message_id);
    }
    Ok(messages)
}

/// Check the mandate of `task`. Then find the peers that the mandate names,
/// if it has one.
///
/// # Errors
///
/// Returns an error when the mandate is not valid, or when the peer lookup
/// fails.
async fn root_member(ctx: &WorkflowContext, task: &AgentTask) -> Result<Option<Member>, String> {
    let Some(mandate) = &task.mandate else {
        return Ok(None);
    };
    mandate
        .validate()
        .map_err(|err| format!("the task mandate is not valid: {err}"))?;
    Ok(Some(discover(ctx, mandate).await?))
}

/// The system prompt of one segment: the task prompt, the skill list and
/// the memory snapshot.
///
/// The snapshot is read once per segment, by an activity, so the prompt does
/// not change inside the segment and replay reads the recorded snapshot.
///
/// Returns the prompt and the flow labels of the memory entries that it
/// holds (issue #2272).
/// The skill list of `task`, fitted to its request cap (issue #3163).
///
/// A list inside its budget is the same text as before the fit. Only a list
/// over the budget asks for [`SKILL_LISTING_FIT_PATCH`]. A history from
/// before the fit holds no marker, so its replay keeps the whole list.
fn skill_listing(ctx: &WorkflowContext, task: &AgentTask) -> Option<String> {
    let budget = skill::listing_budget(task.request_cap());
    let whole = skill::listing(&task.skills, None)?;
    if budget.is_none_or(|budget| whole.len() <= budget) {
        return Some(whole);
    }
    if ctx.patched(SKILL_LISTING_FIT_PATCH) {
        skill::listing(&task.skills, budget)
    } else {
        Some(whole)
    }
}

async fn system_prompt(
    ctx: &WorkflowContext,
    task: &AgentTask,
) -> Result<(Option<String>, BTreeSet<String>), String> {
    // A skill name and summary join the prompt, so each segment checks them
    // first. A durable agent runs its segments outside `drive` (issue #2373).
    if let Some((name, reason)) = skill::first_invalid(&task.skills) {
        return Err(format!(
            "the skill {:?} is not valid: {reason}",
            truncate(name, crate::mesh::MAX_NAME_LEN)
        ));
    }
    // The list holds names and summaries, never a body (issue #2373).
    let list = skill_listing(ctx, task);
    let system = match (task.system.as_deref(), list) {
        (Some(system), Some(list)) if !system.is_empty() => Some(format!("{system}\n\n{list}")),
        (_, Some(list)) => Some(list),
        (system, None) => system.map(str::to_owned),
    };
    let Some(scope) = &task.memory_scope else {
        return Ok((system, BTreeSet::new()));
    };
    let snapshot: MemorySnapshot = ctx
        .execute_activity(&agent_memory_snapshot_info(), scope.clone())
        .await
        .map_err(|e| e.to_string())?;
    // The prompt must not name a tool that the run lacks. The gate keeps the
    // edit head in the replay of a history from before the change.
    let text = if task.memory_tool_scope().is_none() && ctx.patched(READ_ONLY_SNAPSHOT_PATCH) {
        crate::memory::with_access(snapshot.text(), SnapshotAccess::Read)
    } else {
        snapshot.text().to_owned()
    };
    let prompt = system
        .as_ref()
        .map_or_else(|| text.clone(), |system| format!("{system}\n\n{text}"));
    Ok((Some(prompt), snapshot.labels()))
}

/// How one tool round ended.
enum RoundEnd {
    /// Every call has an answer. Ask the model again.
    Continue,
    /// The next request would exceed the request cap. `stopped` is true when
    /// the loop guard or an interrupt also stopped the round.
    Full { stopped: bool },
    /// The loop guard stopped the run.
    Loop,
    /// An interrupt ended the round (issue #2265).
    Interrupted,
}

/// Where one call sits in its run and in the tree, with its recorded flow
/// labels.
#[derive(Debug, Clone, Copy)]
struct Slot<'a> {
    /// The tool round (0-based) of the segment.
    step: u32,
    /// The tool round of the whole tree. The approval name holds it.
    round: u32,
    /// The position of the call in its round.
    position: usize,
    /// The flow labels that the decision recorded for the call. `None` when
    /// the turn recorded no labels, because its worker had no flow rules.
    labels: Option<&'a BTreeSet<String>>,
    /// The flow rules that an approval of the call releases. `None` when no
    /// rule of the deciding worker can be released.
    releases: Option<&'a Released>,
    /// An interrupt may cancel the call once it started (issue #2265).
    interruptible: bool,
    /// The turn listed the tool of the call as one that captures (issue
    /// #3036). Only a run that passed the phase 3 patch reads it.
    captures: bool,
    /// The turn listed the tool of the call as one that compensates (issue
    /// #3037). Only a run that passed the phase 3 patch reads it.
    compensates: bool,
    /// The class that the turn recorded for the call. `None` when the turn
    /// recorded no classes. The tool-call request carries it as the bound
    /// (issue #3000).
    class: Option<&'a CallClass>,
    /// The bound that the pivot rule reads (issue #3002). `None` when the
    /// mode is `Off`.
    bound: Option<&'a Bound>,
    /// The name of the approval signal that released the call (issue
    /// #3021). `None` when no person approved it. The tool-call request
    /// carries it only when the run passed the phase 2 patch.
    approval: Option<&'a str>,
    /// The entry digest that the turn recorded for an imported MCP call
    /// (issue #3061). Only a run where phase 3 acts reads it.
    entry_digest: Option<&'a str>,
}

impl Slot<'_> {
    /// The slot of a round at `step` of the segment and `round` of the
    /// tree. `act` fills the facts of each call.
    const fn round(step: u32, round: u32) -> Self {
        Self {
            step,
            round,
            position: 0,
            labels: None,
            releases: None,
            interruptible: false,
            captures: false,
            compensates: false,
            class: None,
            bound: None,
            approval: None,
            entry_digest: None,
        }
    }

    /// Add the recorded labels of the call to the tree. The decision lets
    /// the call run, so its labels count.
    fn exercise(self, tree: &mut Tree) {
        if let Some(labels) = self.labels {
            tree.exercised.extend(labels.iter().cloned());
        }
    }

    /// Release the rules that the call tripped. Only a person's approval
    /// calls this.
    fn release(self, tree: &mut Tree) {
        if let Some(releases) = self.releases {
            tree.released.extend(releases.iter().cloned());
        }
    }
}

/// The budget of one tool round: the whole next request, with a placeholder
/// answer for each call.
///
/// The request holds the transcript, the assistant turn and every answer. A
/// round that measured the results alone would run a call whose result no
/// request can carry (issue #2040).
///
/// The request also holds the flow state. A call that runs adds its labels,
/// and an approval adds its releases. The recorded turn names both, so the
/// budget adds them for every call that can run.
fn round_budget(
    run: Run<'_>,
    progress: &Progress,
    tree: &Tree,
    turn: &ModelTurn,
    calls: &[ToolCall],
) -> RoundBudget {
    let cap = run.task.request_cap();
    // A task recorded before the whole-request budget measured the results
    // alone. A run in flight must replay as it ran. A zero cap is no cap.
    if !run.task.whole_request_budget || cap == 0 {
        return RoundBudget::results_only(cap);
    }
    let placeholder = placeholder();
    let answers = calls
        .iter()
        .map(|call| ContentPart::ToolResult {
            tool_call_id: call.id.clone(),
            content: placeholder.clone(),
        })
        .collect();
    let answers = ChatMessage {
        role: ChatRole::Tool,
        content: answers,
    };
    // The window holds the size of its messages, so this encodes the answers
    // and the other fields of the request only.
    let mut request = next_request(run, progress, tree, &run.extra_tools(), Vec::new());
    (request.flow_labels, request.flow_released) = flow_after(tree, turn);
    let floor = request_len(
        json_len(&request),
        progress.messages.json_len_with(&answers),
    );
    RoundBudget::new(cap, floor, json_len(&placeholder))
}

/// The flow state after every call of `turn` that can run.
///
/// It adds the labels of each call that the decision does not deny. It adds
/// the releases of each call that waits for an approval.
fn flow_after(tree: &Tree, turn: &ModelTurn) -> (BTreeSet<String>, Released) {
    let mut exercised = tree.exercised.clone();
    let mut released = tree.released.clone();
    for (position, decision) in turn.decisions.iter().enumerate() {
        if matches!(decision, ToolDecision::Deny { .. }) {
            continue;
        }
        exercised.extend(turn.labels.get(position).into_iter().flatten().cloned());
        if matches!(decision, ToolDecision::RequireApproval { .. }) {
            released.extend(turn.releases.get(position).into_iter().flatten().cloned());
        }
    }
    (exercised, released)
}

/// Answer every call of one round in ONE tool message.
///
/// The next request must fit the request cap. When a placeholder answer for
/// each call does not fit, no call runs. The model could not read a result.
///
/// The round drops a result that does not fit, and runs no more calls. The
/// run then ends, so the model never reads a later result. With a reset left
/// and room in the reset window, the run resets instead (issue #2461). A
/// round that the loop guard or an interrupt also stopped never resets. No
/// more calls run after the loop guard stops the run either. Each call still
/// gets an answer, so the transcript stays valid and shows what ran.
async fn run_round(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    tree: &mut Tree,
    slot: Slot<'_>,
    turn: &ModelTurn,
    calls: Vec<ToolCall>,
) -> Result<RoundEnd, String> {
    let task = run.task;
    let (gated, bounds) = gate_turn(run, tree, turn, &calls);
    let decisions = gated.as_deref().unwrap_or(&turn.decisions);
    let round = Round {
        turn,
        decisions,
        calls: &calls,
        bounds: &bounds,
    };
    let mut budget = round_budget(run, progress, tree, turn, &calls);
    // Under `Enforce` each delegation runs inline, so the pivot rule sees
    // each child call (issue #3006). The recorded mode gates it.
    let parallel = kernel::fan_out_bound(tree.mode.mode, task.parallel_children);
    let plan = round_plan(&calls, decisions, run.agent, parallel);
    let mut results = Vec::with_capacity(calls.len());
    let mut full = false;
    let mut looped = false;
    let mut stale = false;
    // The outcomes of the rest of a fan-out that ran (issue #2270).
    let mut fanned: VecDeque<ToolOutcome> = VecDeque::new();
    for (position, call) in calls.iter().enumerate() {
        progress.tool_calls = progress.tool_calls.saturating_add(1);
        let ran = fanned.pop_front();
        // A durable agent takes an interrupt before each call. No later call
        // of the round runs after one. A call of a fan-out ran already.
        if ran.is_none()
            && run.live
            && !progress.interrupted
            && !full
            && !looped
            && take_interrupt(ctx)?
        {
            progress.interrupted = true;
        }
        let mut guard = Settle {
            task,
            budget: &mut budget,
            full: &mut full,
            looped: &mut looped,
        };
        let content = if let Some(outcome) = ran {
            guard.settle(progress, call, outcome.content)
        } else if *guard.full {
            ToolOutcome::error(NOT_RUN_FULL).content
        } else if *guard.looped {
            ToolOutcome::error(NOT_RUN_LOOP).content
        } else if progress.interrupted {
            ToolOutcome::error(NOT_RUN_INTERRUPTED).content
        } else if stale {
            ToolOutcome::error(NOT_RUN_STALE).content
        } else if progress.reset.pending && call.name != SAVE_PROGRESS_TOOL {
            // The reset drops each result of this round unread, so only the
            // notes tool runs.
            ToolOutcome::error(NOT_RUN_RESET).content
        } else if !guard.budget.can_run() {
            // A placeholder for each call exceeds the cap. No result could
            // reach the model, so no call runs.
            *guard.full = true;
            ToolOutcome::error(NOT_RUN_FULL).content
        } else {
            let batch = match plan.get(position) {
                Some(&Step::Lead(len)) => Some(position..position + len),
                _ => None,
            };
            let span = batch.clone().unwrap_or(position..position + 1);
            // With flow rules, the turn decided each call against the labels
            // before the round. A delegation can add the labels of its child.
            // The calls after it then hold a stale decision, so they do not run.
            let expected = recorded_labels(turn, span.clone()).map(|labels| {
                tree.exercised
                    .union(&labels)
                    .cloned()
                    .collect::<BTreeSet<_>>()
            });
            let before = tree.records.len();
            let (outcome, rest) =
                act(ctx, run, progress, tree, slot, round, position, batch).await?;
            if let Some(&Step::Alone(reason)) = plan.get(position) {
                note_serial(ctx, tree, before, call, reason);
            }
            fanned = rest;
            stale = expected.is_some_and(|expected| !tree.exercised.is_subset(&expected));
            let mut guard = Settle {
                task,
                budget: &mut budget,
                full: &mut full,
                looped: &mut looped,
            };
            guard.settle(progress, call, outcome.content)
        };
        results.push(ContentPart::ToolResult {
            tool_call_id: call.id.clone(),
            content,
        });
    }
    progress.messages.push(ChatMessage {
        role: ChatRole::Tool,
        content: results,
    });
    Ok(if full {
        RoundEnd::Full {
            stopped: looped || progress.interrupted,
        }
    } else if looped {
        RoundEnd::Loop
    } else if progress.interrupted {
        RoundEnd::Interrupted
    } else {
        RoundEnd::Continue
    })
}

/// Read the reversibility record of `turn` before its round (issues #2998
/// and #2999).
///
/// Each call counts at decision time, whether it runs or not, as a
/// would-be gate counts. A call counts in `calls`, and in `would_ask` or
/// `would_deny` when the table is stricter than the app layers. A turn
/// with no classes counts as unclassified. An `Off` run counts nothing.
///
/// Returns the decisions under `Enforce`. They add the table term of each
/// call that the workflow runs itself. They deny each call of a turn with
/// no classes. Under `Shadow` it returns `None`, so the recorded decisions
/// stand.
///
/// Also returns the bound of each call, which the pivot rule reads (issue
/// #3002). An `Off` run gets no bound.
///
/// A call of a demoted tool reads at [`demoted_class`], as a call that the
/// workflow gates itself (issue #3005). The activity did not know the
/// demotion, so under `Enforce` the workflow adds its table term. Its
/// recorded waiver index lowers nothing. The run rules still read the class
/// before the demotion, so a demotion lowers no refusal.
///
/// [`demoted_class`]: crate::reversibility::demoted_class
fn gate_turn(
    run: Run<'_>,
    tree: &mut Tree,
    turn: &ModelTurn,
    calls: &[ToolCall],
) -> (Option<Vec<ToolDecision>>, Vec<Bound>) {
    if !tree.mode.is_on() {
        return (None, Vec::new());
    }
    let own: Vec<Own> = calls
        .iter()
        .map(|call| Own {
            class: workflow_class(run, tree.mode.mode, call),
            demoted: is_demoted(&tree.demoted, &native_key(&call.name)),
        })
        .collect();
    let attended = run.task.attended;
    let rules = RunRules {
        read_only_mandate: read_only_mandate(run.task),
        speculative: speculative(run.task),
    };
    let decisions = read_turn(tree.mode, turn, &own, attended, rules, &mut tree.rev);
    (decisions, bounds(tree.mode, turn, &own, attended, rules))
}

/// The signal of the receiver rule: the `read_only` flag of the task
/// mandate (issue #3007).
///
/// A peer segment takes the inbound mandate, and child tasks carry it. The
/// flag `task.read_only` is not the signal, because a heartbeat and a
/// follow-up set it too. They still run the memory tool.
fn read_only_mandate(task: &AgentTask) -> bool {
    task.mandate
        .as_ref()
        .is_some_and(|mandate| mandate.read_only)
}

/// The class of a call that the workflow runs itself, or `None` for any
/// other call (issue #2991).
///
/// The activity sees such a tool only through a generic stand-in, so the
/// workflow reads its class from [`WorkflowRun::class`]. A `delegate` call
/// is durable when its peer names a durable agent.
///
/// - No class row reads the read-only flag of the outbound mandate after
///   issue #2994, so the case passes `false`. A durable `delegate` is P in
///   every case (issue #3007). [`decide`] reads the class of each call
///   again after an `Edit`.
/// - The draw effects of a `sweep` come from the policy that the child
///   reads, met with the effects of the task. So the effects of the task
///   bound them. A task with no effect set reads as effects wider than
///   `ReadOnly`, which fails closed (issue #3008).
///
/// [`WorkflowRun::class`]: crate::reversibility::WorkflowRun::class
fn workflow_class(run: Run<'_>, mode: RevMode, call: &ToolCall) -> Option<CallClass> {
    let durable = call.name == DELEGATE_TOOL
        && run.agent.is_some_and(|agent| {
            delegate_args(&call.arguments)
                .and_then(|args| agent.peers.iter().find(|peer| peer.name == args.agent))
                .is_some_and(|peer| peer.agent.is_some())
        });
    let tool = workflow_run(run.task, &call.name, durable)?;
    Some(tool.class(Case {
        mode,
        read_only_mandate: false,
        draw_effects: run.task.allowed_effects.as_ref(),
    }))
}

/// The recorded turn of a round, with the decisions that the round acts
/// on.
#[derive(Clone, Copy)]
struct Round<'a> {
    /// The recorded turn.
    turn: &'a ModelTurn,
    /// The decision of each call. It is the recorded list, unless
    /// [`gate_turn`] changed it under `Enforce`.
    decisions: &'a [ToolDecision],
    /// The calls of the turn.
    calls: &'a [ToolCall],
    /// The bound of each call. It is empty when the mode is `Off`.
    bounds: &'a [Bound],
}

/// Run the call at `position`, or the fan-out `batch` that starts there.
///
/// Returns the outcome of the call, and the outcomes of the rest of the
/// batch.
#[allow(clippy::too_many_arguments)]
async fn act(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    tree: &mut Tree,
    slot: Slot<'_>,
    round: Round<'_>,
    position: usize,
    batch: Option<std::ops::Range<usize>>,
) -> Result<(ToolOutcome, VecDeque<ToolOutcome>), String> {
    let Round {
        turn,
        decisions,
        calls,
        bounds,
    } = round;
    if let (Some(span), Some(agent)) = (batch, run.agent) {
        for at in span.clone() {
            Slot {
                position: at,
                labels: turn.labels.get(at),
                ..slot
            }
            .exercise(tree);
        }
        // Each sibling is an opaque step of the parent unit (issue #3006).
        // With the mode `Off` no call has a bound, so none counts.
        let opaque = bounds.get(span.clone()).unwrap_or_default();
        let mut outcomes: VecDeque<ToolOutcome> =
            fan_out(ctx, run, agent, progress, tree, &calls[span], opaque)
                .await?
                .into();
        let first = outcomes
            .pop_front()
            .unwrap_or_else(|| ToolOutcome::error(NOT_RUN_FULL));
        return Ok((first, outcomes));
    }
    // A recorded turn always holds one decision per call. A missing one
    // denies the call rather than guess.
    let decision = decisions
        .get(position)
        .cloned()
        .unwrap_or_else(|| ToolDecision::Deny {
            reason: NO_DECISION.to_owned(),
        });
    let at = Slot {
        position,
        labels: turn.labels.get(position),
        releases: turn.releases.get(position),
        interruptible: turn.interruptible.get(position).copied().unwrap_or(false),
        captures: u32::try_from(position).is_ok_and(|at| turn.captures.contains(&at)),
        compensates: u32::try_from(position).is_ok_and(|at| turn.compensates.contains(&at)),
        class: recorded_class_at(turn, calls.len(), position),
        bound: bounds.get(position),
        entry_digest: recorded_entry_digest(turn, position),
        ..slot
    };
    let call = calls[position].clone();
    let outcome = decide(ctx, run, progress, tree, at, call, decision).await?;
    Ok((outcome, VecDeque::new()))
}

/// The class that `turn` recorded for the call at `position`.
///
/// A turn records one class for each call, or none. A list of another
/// length is unclassified, as [`gate_turn`] reads it, so no call takes a
/// bound from it.
fn recorded_class_at(turn: &ModelTurn, calls: usize, position: usize) -> Option<&CallClass> {
    if turn.classes.len() == calls {
        turn.classes.get(position)
    } else {
        None
    }
}

/// The entry digest that `turn` recorded for the imported call at
/// `position`, or `None` (issue #3061).
fn recorded_entry_digest(turn: &ModelTurn, position: usize) -> Option<&str> {
    let at = u32::try_from(position).ok()?;
    turn.entry_digests.get(&at).map(String::as_str)
}

/// The union of the recorded labels of the calls in `span`, or `None` when
/// the turn recorded no labels.
fn recorded_labels(turn: &ModelTurn, span: std::ops::Range<usize>) -> Option<BTreeSet<String>> {
    let mut union: Option<BTreeSet<String>> = None;
    for labels in span.filter_map(|at| turn.labels.get(at)) {
        union
            .get_or_insert_with(BTreeSet::new)
            .extend(labels.iter().cloned());
    }
    union
}

/// The checks that each answered call of a round passes: the loop guard and
/// the request cap.
struct Settle<'a, 'b> {
    task: &'a AgentTask,
    budget: &'b mut RoundBudget,
    full: &'b mut bool,
    looped: &'b mut bool,
}

impl Settle<'_, '_> {
    /// Record the call with the loop guard, then fit its result to the
    /// request cap. A result that does not fit is dropped.
    fn settle(&mut self, progress: &mut Progress, call: &ToolCall, mut content: String) -> String {
        match progress
            .tracker
            .record(&self.task.loop_guard, &call.name, &call.arguments, &content)
        {
            LoopVerdict::Ok => {}
            LoopVerdict::Warn(repeats) => content.push_str(&warning_note(&call.name, repeats)),
            LoopVerdict::Stop(_) => *self.looped = true,
        }
        if !*self.full && self.budget.admit(json_len(&content)) {
            content
        } else {
            *self.full = true;
            ToolOutcome::error(DROPPED_FULL).content
        }
    }
}

/// The fan-out plan of one round (issues #2270 and #2483).
///
/// A batch is two or more calls in a row. The policy allows each call, and
/// each call delegates to an inline peer. A batch holds at most `bound`
/// calls. A gated delegation, or one to a durable peer, runs alone, as
/// before. The step of each delegation that runs alone names why.
fn round_plan(
    calls: &[ToolCall],
    decisions: &[ToolDecision],
    agent: Option<&Member>,
    bound: u32,
) -> Vec<Step> {
    let bound = usize::try_from(bound.min(MAX_PARALLEL_CHILDREN)).unwrap_or(1);
    let Some(agent) = agent else {
        return vec![Step::Skip; calls.len()];
    };
    let fits: Vec<Fit> = calls
        .iter()
        .enumerate()
        .map(|(position, call)| fit(call, decisions.get(position), agent))
        .collect();
    fan_out_plan(&fits, bound)
}

/// What one call is to a fan-out. A call to a peer that the roster does not
/// name is refused, so the plan does not touch it. A person can edit the
/// target of a gated call, so a gated call is `Gated` whatever peer it names.
fn fit(call: &ToolCall, decision: Option<&ToolDecision>, agent: &Member) -> Fit {
    if call.name != DELEGATE_TOOL {
        return Fit::Other;
    }
    match decision {
        None | Some(ToolDecision::Deny { .. }) => return Fit::Other,
        Some(ToolDecision::RequireApproval { .. }) => return Fit::Gated,
        Some(ToolDecision::Allow) => {}
    }
    // A call with a sample never joins a batch. Before the patch gate it
    // did not decode, so an old history plans the same round.
    if holds_sample(&call.arguments) {
        return Fit::Other;
    }
    let Some(peer) = delegate_args(&call.arguments)
        .and_then(|args| agent.peers.iter().find(|peer| peer.name == args.agent))
    else {
        return Fit::Other;
    };
    if peer.agent.is_some() {
        Fit::Durable
    } else {
        Fit::Batchable
    }
}

/// Write `reason` on the record of a delegation that ran alone (issue
/// #2483).
///
/// The call pushes its own record last, after the records of its subtree.
/// A refused delegation did not run, so its record keeps no reason. This
/// includes a durable peer that refuses the message. A message with no
/// reply went out, so its record keeps its serial reason (issue #2484). A
/// person can also reject a gated call. It then pushes no record.
fn note_serial(
    ctx: &WorkflowContext,
    tree: &mut Tree,
    before: usize,
    call: &ToolCall,
    reason: SerialReason,
) {
    let Some(record) = tree.records.get_mut(before..).and_then(<[_]>::last_mut) else {
        return;
    };
    if record.refusal.is_some_and(|refusal| !refusal.unanswered()) {
        return;
    }
    record.serial = Some(reason);
    // Replay runs this code again. The record is the durable trace, so the
    // log line fires only once.
    if !ctx.is_replaying() {
        tracing::debug!(
            call_id = %call.id,
            chain = ?record.chain,
            reason = reason.code(),
            "a delegation ran alone"
        );
    }
}

/// The longest answer that the round writes for a call with no result.
///
/// The round budget reserves it for every call, so any fixed answer fits the
/// next request in its place.
fn placeholder() -> String {
    [
        DROPPED_FULL,
        NOT_RUN_FULL,
        NOT_RUN_LOOP,
        NOT_RUN_STALE,
        NOT_RUN_INTERRUPTED,
        NOT_RUN_RESET,
        INTERRUPTED_CALL,
        INTERRUPTED_APPROVAL,
    ]
    .into_iter()
    .map(|message| ToolOutcome::error(message).content)
    .max_by_key(json_len)
    .unwrap_or_default()
}

/// The answer to a call whose result would exceed the request cap.
const DROPPED_FULL: &str =
    "the call ran, but its result was dropped: the next request would exceed the request cap";

/// The answer to a call that did not run because the next request would
/// exceed the request cap.
const NOT_RUN_FULL: &str = "the call did not run: the next request would exceed the request cap";

/// The answer to a call that did not run because the loop guard stopped the
/// run.
const NOT_RUN_LOOP: &str = "the call did not run: the loop guard stopped the run";

/// The answer to a call that did not run because a person interrupted the op.
const NOT_RUN_INTERRUPTED: &str = "the call did not run: a person interrupted this op";

/// The answer to a call that an interrupt cancelled while it ran. Only a tool
/// that opts in can get it.
const INTERRUPTED_CALL: &str = "the call was cancelled: a person interrupted this op";

/// The answer to a gated call whose approval wait an interrupt ended.
const INTERRUPTED_APPROVAL: &str =
    "denied: a person interrupted this op while the call waited for an approval";

/// The answer to a call of a save turn other than `save_progress` (issue
/// #2453). The reset after the turn drops each result unread.
const NOT_RUN_RESET: &str =
    "the call did not run: your context resets now, so only save_progress runs in this turn";

/// The answer to a call that did not run because a delegation earlier in the
/// round added flow labels after the decision.
const NOT_RUN_STALE: &str = "the call did not run: a delegation earlier in this turn \
     changed the flow labels, so its decision is stale; call it again to get a new decision";

/// How the workflow ended a call before the call acted (issue #3027).
///
/// Each variant holds the text that the model reads. Under the phase 2
/// patch the outcome is `NoEffect`, by basis 1, because nothing ran.
#[derive(Debug, Clone, Copy)]
enum CallEnd<'a> {
    /// A policy Deny, a probe refusal or a run rule. It holds the reason.
    Denied(&'a str),
    /// A reviewer rejected the call. It holds the reason.
    Rejected(&'a str),
    /// The decision was not a readable approval. It holds why.
    Unreadable(&'a str),
    /// No approval arrived within this many seconds.
    TimedOut(u64),
    /// An interrupt ended the approval wait.
    InterruptedApproval,
    /// An interrupt ended the connect wait of an authorization.
    InterruptedAuthorization,
}

impl CallEnd<'_> {
    /// The outcome that the model reads, with its kind in a run of `mode`.
    fn outcome(self, mode: RevRun) -> ToolOutcome {
        let text = match self {
            Self::Denied(reason) => format!("denied by policy: {reason}"),
            Self::Rejected(reason) => format!("a reviewer rejected this call: {reason}"),
            Self::Unreadable(why) => {
                format!("denied: the decision was not a readable approval ({why})")
            }
            Self::TimedOut(secs) => format!("denied: no approval arrived within {secs}s"),
            Self::InterruptedApproval => INTERRUPTED_APPROVAL.to_owned(),
            Self::InterruptedAuthorization => INTERRUPTED_AUTHORIZATION.to_owned(),
        };
        made::mark(mode, ToolOutcome::error(&text), Made::Refused)
    }
}

/// The outcome of a call that an interrupt cancelled while it ran (P4,
/// issue #3027).
///
/// `class` is the class that the turn recorded for the call. The call is
/// `Unknown{Interrupted}` unless that class is confined or a trusted read.
fn interrupted_call(mode: RevRun, class: Option<&CallClass>) -> ToolOutcome {
    made::mark(
        mode,
        ToolOutcome::error(INTERRUPTED_CALL),
        Made::Interrupted(class),
    )
}

/// Act on one recorded policy decision.
///
/// The recorded flow labels of the call join the tree labels when the
/// decision lets the call run. Under `Enforce` the pivot rule can park
/// the call first (issue #3003).
async fn decide(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    tree: &mut Tree,
    slot: Slot<'_>,
    call: ToolCall,
    decision: ToolDecision,
) -> Result<ToolOutcome, String> {
    let probe = run.task.probe.is_some();
    let pending = pending_gated(ctx, tree, &call.name)?;
    let sole = pending_load(tree, slot, &decision, pending, probe);
    let decision = park(tree, slot, decision, sole);
    let decision = pending_gate(tree, &call.name, decision, probe);
    match decision {
        ToolDecision::Allow => {
            slot.exercise(tree);
            let step = UnitStep::start(tree, slot, &call.name, false, sole);
            let (outcome, path) = run_tool(ctx, run, progress, tree, slot, call).await?;
            UnitStep::finish(step, tree, path.reached(&outcome));
            Ok(outcome)
        }
        ToolDecision::Deny { reason } => Ok(CallEnd::Denied(&reason).outcome(tree.mode)),
        ToolDecision::RequireApproval { reason } => {
            gated_call(ctx, run, progress, tree, slot, call, reason).await
        }
    }
}

/// The decision of a call after the pivot rule (issue #3003).
///
/// Under `Enforce` a pivot-rule Ask parks the call with the boundary text
/// of hub section 1.5. The Ask counts in `pivot_asks` here, when it is
/// the only term that asks. The approval then adds no second count. A
/// tree under `Shadow`, or with the mode `Off`, keeps the decision.
///
/// `pending` says that the call counted in `pending_gates`. The pivot Ask
/// then counts nothing, so the added-load counts stay disjoint.
fn park(tree: &mut Tree, slot: Slot<'_>, decision: ToolDecision, pending: bool) -> ToolDecision {
    let Some(bound) = slot.bound else {
        return decision;
    };
    if tree.unit.shadow {
        return decision;
    }
    let gate = tree.unit.gate(bound.class.as_ref());
    let recorded = match decision {
        ToolDecision::Allow => Gate::Allow,
        ToolDecision::RequireApproval { .. } => Gate::Ask,
        ToolDecision::Deny { .. } => Gate::Deny,
    };
    if !pending && !bound.refused && pivot_load(gate.pivot, bound.table, recorded) {
        tree.rev.pivot_asks = tree.rev.pivot_asks.saturating_add(1);
    }
    tree.unit.park(gate, decision)
}

/// Whether the pending state of the tree gates the next call of `tool`
/// (issues #3024 and #3028).
///
/// - Under `Enforce` with the phase 2 patch, the workflow first drains the
///   answer signal of each entry of the tool. An answer that arrived lifts
///   its entry first.
/// - Under `Shadow` with the patch, the shadow pending set answers. It
///   drains no signal.
/// - Any other run, and a tool with nothing pending, reads no signal and
///   is not gated.
///
/// # Errors
///
/// Returns the engine error of a failed drain.
fn pending_gated(ctx: &WorkflowContext, tree: &mut Tree, tool: &str) -> Result<bool, String> {
    if shadows(tree.mode) {
        return Ok(pending::gates(&tree.shadow_pending, tool));
    }
    if !reconciles(tree.mode) || !tree.unresolved.contains_key(tool) {
        return Ok(false);
    }
    drain_answers(ctx, &mut tree.unresolved, tool)?;
    // The map held this tool, so an answer that empties it clears the
    // attribute (issue #3026).
    mark_unresolved(ctx, true, &tree.unresolved);
    Ok(pending::gates(&tree.unresolved, tool))
}

/// Fold each answer that arrived for an entry of `tool` in `map`.
///
/// # Errors
///
/// Returns the engine error of a failed drain.
fn drain_answers(ctx: &WorkflowContext, map: &mut Unresolveds, tool: &str) -> Result<(), String> {
    for name in pending::answer_signals(map, tool) {
        for payload in ctx
            .drain_signals_raw(&name)
            .map_err(|err| err.to_string())?
        {
            pending::answer(map, tool, &name, payload);
        }
    }
    Ok(())
}

/// Fold each answer that arrived for an entry of any tool in `map`.
///
/// A durable agent calls it at the start of each op. A run passes no
/// signal that it read to the next run at continue-as-new. So an answer
/// that only a later call would drain is lost at the checkpoint. A map
/// with no entry drains nothing, so it records nothing new.
///
/// # Errors
///
/// Returns the engine error of a failed drain.
pub(crate) fn drain_all_answers(
    ctx: &WorkflowContext,
    map: &mut Unresolveds,
) -> Result<(), String> {
    let tools: Vec<String> = map.keys().cloned().collect();
    for tool in tools {
        drain_answers(ctx, map, &tool)?;
    }
    Ok(())
}

/// Count the call in `pending_gates` when the pending gate asks for it and
/// no stricter term adds load (issue #3028). Returns whether it counted.
///
/// The count follows hub section 1.3. Terms 1 and 3 and the app layers
/// must allow the call. A pivot-rule Ask does not stop the count. The
/// pending gate then wins the tie, as its text leads the reason of the
/// notice. In a probe the gate refuses, and the speculative rule refuses
/// first, so a probe counts nothing here.
fn pending_load(
    tree: &mut Tree,
    slot: Slot<'_>,
    decision: &ToolDecision,
    pending: bool,
    probe: bool,
) -> bool {
    let Some(bound) = slot.bound else {
        return false;
    };
    let sole = pending
        && !probe
        && !bound.refused
        && bound.table == Gate::Allow
        && matches!(decision, ToolDecision::Allow);
    if sole {
        tree.rev.pending_gates = tree.rev.pending_gates.saturating_add(1);
    }
    sole
}

/// The decision of a call after the pending gate (issue #3024).
///
/// Only a run under `Enforce` that passed the phase 2 patch gates.
/// [`pending_gated`] drained the answers first. The kernel gate then asks,
/// or refuses at once in a probe. Any other run, and a tool with nothing
/// pending, keeps the decision.
fn pending_gate(tree: &Tree, tool: &str, decision: ToolDecision, probe: bool) -> ToolDecision {
    if !reconciles(tree.mode) {
        return decision;
    }
    pending_decision(decision, tree.unresolved.get(tool), tool, probe)
}

/// Wait for a decision on one gated call, then run it or refuse it.
///
/// The call first sends one notice. The wait then races the call's own
/// approval signal against a durable deadline. A missing decision denies the
/// call, so an unattended run keeps moving. A payload that is not an
/// `Approval` denies the call too. It never fails the run.
async fn gated_call(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    tree: &mut Tree,
    slot: Slot<'_>,
    mut call: ToolCall,
    reason: String,
) -> Result<ToolOutcome, String> {
    let task = run.task;
    let name = approval_signal(slot.round, slot.position, &call.id);
    let timeout = Duration::from_secs(task.approval_timeout_secs);
    // A probe run sends no notice. Nobody answers it.
    if task.probe.is_none() && notice_gate(ctx)? {
        let parked = parked_call(ctx, run, progress, &name, &call, reason);
        // The result changes nothing. Only a decision releases the call.
        if notice_fits(ctx, &parked)? {
            notify(ctx, parked).await?;
        }
    }
    let decision = if run.live {
        let Some(decision) = live_decision(ctx, &name, timeout).await? else {
            progress.interrupted = true;
            return Ok(CallEnd::InterruptedApproval.outcome(tree.mode));
        };
        decision
    } else {
        await_decision::<Approval>(ctx, &name, timeout).await?
    };
    // The tool reads the name of the signal that released it (issue
    // #3021). `run_tool` sends it only under the phase 2 patch.
    let approved = Slot {
        approval: Some(&name),
        ..slot
    };
    // An approval releases one call. It never lifts a pending entry, so the
    // next call of the tool asks again (issue #3024).
    if matches!(
        decision,
        Decision::Decided(Approval::Approve | Approval::Edit { .. })
    ) {
        let held = !tree.unresolved.is_empty();
        pending::approve(&mut tree.unresolved, &call.name);
        mark_unresolved(ctx, held, &tree.unresolved);
    }
    match decision {
        Decision::Decided(Approval::Approve) => {
            approved_call(ctx, run, progress, tree, approved, call).await
        }
        Decision::Decided(Approval::Edit { arguments }) => {
            call.arguments = arguments;
            approved_call(ctx, run, progress, tree, approved, call).await
        }
        Decision::Decided(Approval::Reject { reason }) => {
            Ok(CallEnd::Rejected(&reason).outcome(tree.mode))
        }
        Decision::Unreadable(why) => Ok(CallEnd::Unreadable(&why).outcome(tree.mode)),
        Decision::TimedOut => Ok(CallEnd::TimedOut(task.approval_timeout_secs).outcome(tree.mode)),
    }
}

/// Run a call that a person approved. The approval releases the flow
/// rules that the call tripped. An approval of a pivot-rule Ask opens the
/// next unit (issue #3002). An `Edit` is such an approval too (issue
/// #3003).
///
/// An `Edit` can change the peer of a `delegate`, so the workflow reads the
/// bound of the edited call again (issue #3007). The receiver rule then
/// reads the new bound too. A harness tool keeps its bound, because its
/// class follows the tool name, and an `Edit` cannot change the name.
async fn approved_call(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    tree: &mut Tree,
    slot: Slot<'_>,
    call: ToolCall,
) -> Result<ToolOutcome, String> {
    let edited = slot
        .bound
        .and_then(|bound| edited_bound(run, tree, bound, &call));
    let slot = edited.as_ref().map_or(slot, |(bound, _)| Slot {
        bound: Some(bound),
        ..slot
    });
    // An edited bound is refused only when the decision before the `Edit`
    // was not, so the call counts one refusal at most.
    if let Some(reason) = edited.as_ref().and_then(|(_, refusal)| *refusal) {
        if !tree.unit.shadow {
            return Ok(CallEnd::Denied(reason).outcome(tree.mode));
        }
        let count = if reason == SPECULATIVE {
            &mut tree.rev.speculative_refusals
        } else {
            &mut tree.rev.receiver_refusals
        };
        *count = count.saturating_add(1);
    }
    slot.exercise(tree);
    slot.release(tree);
    let step = UnitStep::start(tree, slot, &call.name, true, false);
    let (outcome, path) = run_tool(ctx, run, progress, tree, slot, call).await?;
    UnitStep::finish(step, tree, path.reached(&outcome));
    Ok(outcome)
}

/// The bound of a workflow-run call that a person edited, or `None` when
/// the bound stays (issue #3007). The bound comes with the reason of a new
/// refusal of a run rule.
///
/// - Only a workflow-run tool can change its class with its arguments.
/// - An edited bound takes no waiver, because the turn matched none for a
///   tool that the workflow runs.
/// - A demoted tool keeps its demoted bound and table term. The run rules
///   still read its edited class, so an `Edit` cannot escape the receiver
///   rule (issue #3005).
/// - A new refusal is set only when the old bound had none, so a call
///   counts one refusal at most. A draw or a probe reads the speculative
///   rule before the receiver rule (issue #3008).
fn edited_bound(
    run: Run<'_>,
    tree: &Tree,
    bound: &Bound,
    call: &ToolCall,
) -> Option<(Bound, Option<&'static str>)> {
    let demoted = is_demoted(&tree.demoted, &native_key(&call.name));
    let class = workflow_class(run, tree.mode.mode, call)?;
    if !demoted && bound.class.as_ref() == Some(&class) {
        return None;
    }
    let rules = RunRules {
        read_only_mandate: read_only_mandate(run.task),
        speculative: speculative(run.task),
    };
    let lifted = tree.mode.acts();
    let refusal = run_rule(rules, &class, (demoted, lifted)).filter(|_| !bound.refused);
    if demoted {
        let refused = Bound {
            refused: true,
            ..bound.clone()
        };
        return refusal.map(|reason| (refused, Some(reason)));
    }
    let modifiers = Modifiers {
        waived: false,
        attended: run.task.attended,
        lifted,
    };
    let edited = Bound {
        table: table_term(&class, modifiers),
        refused: refusal.is_some(),
        class: Some(class),
    };
    Some((edited, refusal))
}

/// One call as a step of the unit of its run tree (issue #3002).
///
/// The gate reads the bound role of the call, but the phase moves on its
/// outcome role (hub section 1.5).
struct UnitStep<'a> {
    /// The class that the gate read.
    bound: Option<&'a CallClass>,
    /// The call ran past a pivot-rule Ask with no approval.
    unapproved: bool,
    /// The tool key of the call. A violation demotes it (issue #3005).
    key: String,
    /// The turn listed the tool as one that compensates (issue #3033).
    compensates: bool,
}

impl<'a> UnitStep<'a> {
    /// Start a call that its decision lets run. `None` when the mode is
    /// `Off`, so nothing moves.
    ///
    /// A pivot-rule Ask counts in `pivot_asks` when it is the only term
    /// that asks. A call that a person approved had an Ask before, so it
    /// adds no load here. Under `Enforce` [`park`] counted that Ask. Under
    /// `Shadow` the run treats the Ask as approved. A call that counted in
    /// `pending_gates` counts no pivot Ask either (issue #3028).
    fn start(
        tree: &mut Tree,
        slot: Slot<'a>,
        tool: &str,
        approved: bool,
        pending: bool,
    ) -> Option<Self> {
        tree.accepted = None;
        let bound = slot.bound?;
        let gate = tree.unit.gate(bound.class.as_ref());
        let recorded = if approved { Gate::Ask } else { Gate::Allow };
        // A call that a run rule refused counted there. Under `Shadow` it
        // runs, but its pivot Ask adds no second load.
        if !pending && !bound.refused && pivot_load(gate.pivot, bound.table, recorded) {
            tree.rev.pivot_asks = tree.rev.pivot_asks.saturating_add(1);
        }
        let unapproved = tree.unit.dispatch(gate, approved, &mut tree.rev);
        Some(Self {
            bound: bound.class.as_ref(),
            unapproved,
            key: native_key(tool),
            compensates: slot.compensates,
        })
    }

    /// Fold the outcome of the call into the current unit. An inline
    /// delegation runs its child calls in between, on the same unit.
    ///
    /// A violation raises the phase and adds to the counts of the unit and
    /// the tree. It also demotes the tool, so later turns gate it at the
    /// top cell (issue #3005). Calls later in the same turn keep the bound
    /// that the gate read at the start of the round.
    ///
    /// A run that passed the phase 2 patch folds the recorded kind of the
    /// outcome (issue #3022). Any other run keeps the landing of phase 1.
    fn finish(step: Option<Self>, tree: &mut Tree, reached: Reached<'_>) {
        if let Some(step) = step {
            // The capture of a call lowers its class only on an enforced
            // precondition (V23, issue #3052).
            let accepted = tree.accepted.take();
            let (role, violation) = fold_accepted(
                step.bound,
                &reached,
                step.unapproved,
                tree.mode,
                accepted,
                step.compensates,
            );
            // A sent durable-peer Ask is one opaque step (issue #3007), and so
            // is a started sweep whose draws may do more than read (issue
            // #3008). A Local sweep is no opaque P step.
            if matches!(reached, Reached::Sent(_)) && role == Some(Role::P) {
                tree.rev.opaque_steps = tree.rev.opaque_steps.saturating_add(1);
            }
            // A ran outcome with no class comes from an old worker that
            // dropped `rev`, a mandate refusal or an unknown tool (#2995).
            if matches!(reached, Reached::Ran(outcome) if outcome.class.is_none()) {
                tree.rev.unclassified_outcomes = tree.rev.unclassified_outcomes.saturating_add(1);
            }
            count_unknown(tree.mode, &reached, &mut tree.rev);
            tree.unit.settle(role, violation, &mut tree.rev);
            if violation {
                tree.violations = kernel::strike(tree.violations, true);
                demote(&mut tree.demoted, step.key);
            }
        }
    }
}

/// The path that a dispatched call took. The landing of the call reads it
/// (issue #2995), because a refusal and a tool error look the same on the
/// wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Path {
    /// The tool-call activity ran the call.
    Ran,
    /// The workflow ran a tool of its own.
    Own,
    /// The call ended on an authorization ask.
    Asked,
    /// An interrupt won the race against the call.
    Interrupted,
    /// The message of a durable-peer Ask went out (issue #3007), or a sweep
    /// started its child (issue #3008). The reply does not change the
    /// landing.
    Sent,
    /// The workflow refused a tool of its own before it acted: a refused
    /// delegation or a refused peer send.
    NotRun,
}

impl Path {
    /// The landing input of the call that ended with `outcome`.
    const fn reached(self, outcome: &ToolOutcome) -> Reached<'_> {
        match self {
            Self::Ran => Reached::Ran(outcome),
            Self::Own => Reached::Own(outcome),
            Self::Asked => Reached::Asked,
            Self::Interrupted => Reached::Interrupted(outcome),
            Self::Sent => Reached::Sent(outcome),
            Self::NotRun => Reached::NotRun,
        }
    }
}

/// Ask the patch gate of the notice. See [`APPROVAL_NOTICE_PROBE`].
fn notice_gate(ctx: &WorkflowContext) -> Result<bool, String> {
    ctx.try_wait_for_signal(APPROVAL_NOTICE_PROBE)
        .map_err(|err| err.to_string())?;
    Ok(ctx.patched(APPROVAL_NOTICE_PATCH))
}

/// Record whether the notice input fits the caps. See
/// [`APPROVAL_NOTICE_FITS`].
fn notice_fits(ctx: &WorkflowContext, parked: &ParkedCall) -> Result<bool, String> {
    let input = serde_json::to_value(parked).map_err(|err| err.to_string())?;
    let name = agent_approval_notice_info().name;
    ctx.side_effect(APPROVAL_NOTICE_FITS, || {
        ctx.activity_input_fits(name, &input)
    })
    .map_err(|err| err.to_string())
}

/// The notice input of one gated call.
///
/// The arguments are cut to the tool result cap. The reason is cut to the
/// reason cut of a full turn. Each escaped byte of the reason grows the input
/// up to six times, so a small cut keeps the whole input under the cap.
fn parked_call(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &Progress,
    signal: &str,
    call: &ToolCall,
    reason: String,
) -> ParkedCall {
    let task = run.task;
    let max = max_tool_result_bytes(task.request_cap());
    let (arguments, arguments_truncated) = cut_arguments(call.arguments.clone(), max);
    let agent_id = parked_agent(ctx);
    ParkedCall {
        run_id: RunId::new(progress.run_id.clone()),
        execution_id: ctx.execution_id(),
        agent_id,
        session_id: task.session_id.clone(),
        signal: signal.to_owned(),
        tool: call.name.clone(),
        reason: cut_bytes(reason, REASON_CUT_BYTES.min(max)),
        arguments,
        arguments_truncated,
        timeout_secs: task.approval_timeout_secs,
    }
}

/// Wait for a decision on one gated call of a durable agent, or an interrupt.
///
/// Returns `None` when an interrupt won the race.
async fn live_decision(
    ctx: &WorkflowContext,
    name: &str,
    timeout: Duration,
) -> Result<Option<Decision<Approval>>, String> {
    // A list query shows the wait. The upsert appends no event.
    let status = |name: &str| {
        let attrs = [("agent_status".to_owned(), Some(serde_json::json!(name)))];
        if let Err(err) = ctx.upsert_search_attrs(attrs) {
            tracing::warn!(error = %err, "the agent status was not set");
        }
    };
    status("waiting_approval");
    let winner = ctx
        .race()
        .signal(name)
        .signal(INTERRUPT_SIGNAL)
        .timer(timeout)
        .run()
        .await
        .map_err(|err| err.to_string())?;
    status("running");
    Ok(match winner.index {
        0 => Some(decode_decision(Some(winner.value))),
        1 => None,
        _ => Some(Decision::TimedOut),
    })
}

/// The outcome of a follow-up, notes or state memory call that the
/// workflow ran, with its kind in a run of `mode` (issue #3027).
///
/// Such a tool acts only when it succeeds. Each of its errors refuses
/// before any change, so an error is `NoEffect`.
fn own_outcome(mode: RevRun, outcome: ToolOutcome) -> ToolOutcome {
    let ended = if outcome.is_error {
        Made::Refused
    } else {
        Made::Acted
    };
    made::mark(mode, outcome, ended)
}

/// Run one tool call. Returns its outcome and the path that it took.
///
/// The follow-up tool, the notes tool and the delegate tool run in the
/// workflow. Every other call is a durable activity.
async fn run_tool(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    tree: &mut Tree,
    slot: Slot<'_>,
    call: ToolCall,
) -> Result<(ToolOutcome, Path), String> {
    let mode = tree.mode;
    let own = |outcome: ToolOutcome| (own_outcome(mode, outcome), Path::Own);
    let task = run.task;
    if let Some(settings) = task.followups.filter(|_| call.name == FOLLOWUP_TOOL) {
        let cap = task.request_cap();
        return Ok(own(book_followup(
            &settings, cap, progress, tree, slot, &call,
        )));
    }
    if let Some(settings) = task
        .context_reset
        .filter(|_| call.name == SAVE_PROGRESS_TOOL)
    {
        let before = progress.reset.notes.clone();
        let outcome = save_notes(&settings, task.request_cap(), progress, tree, &call);
        if !outcome.is_error {
            note_held(tree, progress, slot, &call.id, Held::Notes(before));
        }
        return Ok(own(outcome));
    }
    if let Some(settings) = task.sweep.as_deref().filter(|_| call.name == SWEEP_TOOL) {
        // The sweep future holds a whole child result, so it goes on the
        // heap. Each caller of the tool round keeps its size.
        return Box::pin(sweep(ctx, task, progress, tree, settings, &call)).await;
    }
    // State memory is edited in the workflow, so the edit commits with the
    // op (issue #2273).
    if call.name == MEMORY_TOOL && task.memory_in_state && progress.memory.is_some() {
        // The tool is not offered to a segment that may not write memory. A
        // call to it anyway gets an error, so no policy can let it through.
        if !task.memory_writable() {
            return Ok(own(ToolOutcome::error(
                "the memory is read-only in this segment",
            )));
        }
        return Ok(own(edit_state_memory(progress, tree, slot, &call)));
    }
    // Under a mandate, the workflow owns the name `delegate`, even with no
    // peer to ask. Such a call gets a named refusal.
    if let Some(agent) = run.agent.filter(|_| call.name == DELEGATE_TOOL) {
        // An inline delegation adds its entry before each entry of its
        // child, in the unit that it started in (issue #3044).
        let at = (tree.unit.seq, tree.registry.len());
        let (outcome, path) = delegate(ctx, run, agent, progress, tree, &call).await?;
        if path == Path::Own {
            note_held_at(tree, progress, slot, &call.id, (Held::Delegate, at));
        }
        return Ok((outcome, path));
    }
    // The body comes from the recorded task, so the activity needs no
    // lookup (issue #2373). A run with no skills offers no such tool.
    let wants_skill = call.name == LOAD_SKILL_TOOL && !task.skills.is_empty();
    let mut request = tool_request(run, progress, tree, slot, call);
    if wants_skill {
        request.skill = Some(skill::lookup(
            &task.skills,
            &request.call.arguments,
            skill_room(task.request_cap(), &request),
        ));
    }
    // A run that passed the phase 3 patch records the capture after the
    // approval gate and before the dispatch (issue #3036). A refused capture
    // runs nothing, so the call takes no effect. Only `Enforce` captures, so
    // a `Shadow` call takes the plain path of phase 2 (issue #3052).
    let mut capture = None;
    if tree.mode.acts() && slot.captures {
        match capture_call(ctx, &request).await? {
            Ok(classified) => {
                // The capture binds the precondition, never the before-image
                // (issue #3037). A reconcile reads it whole (issue #3042).
                request.precondition = classified.precondition().cloned();
                capture = Some(classified);
            }
            Err(refused) => {
                return Ok((made::mark(mode, refused, Made::Refused), Path::NotRun));
            }
        }
    }
    // Only a tool that compensates gets an undo intent (issue #3037). A
    // `Shadow` call gets none, so it mints no token (issue #3052).
    if tree.mode.acts() && slot.compensates {
        request.undo_intent = Some(UndoIntent::Token);
    }
    // The digest of the entry that the decision applied to an imported tool
    // comes from the recorded turn, never from the live manifest (issue
    // #3061). So a manifest change after the decision replays unchanged.
    // Only `agent_tool_effect` reads it, so the call goes there.
    if tree.mode.acts() {
        request.entry_digest = slot.entry_digest.map(str::to_owned);
    }
    // The capture gives its class to pivot accounting, which a precondition
    // that the call echoes may lower (V23, issue #3052).
    let held = capture
        .as_ref()
        .map(|classified| (classified.class(), binds(classified.precondition())));
    // Such a request goes only to `agent_tool_effect` (M6). An old worker
    // lacks it, so it never runs the write unguarded (R12).
    let captured = capture.is_some();
    let route = if routes_to_effect(captured, request.precondition.as_ref(), request.undo_intent)
        || request.entry_digest.is_some()
    {
        Route::Effect
    } else {
        Route::Call
    };
    // Only a `Shadow` run with the patch keeps the facts of its shadow
    // entry (issue #3028).
    let shadow = shadows(tree.mode).then(|| Called::of(&request));
    // The request records the head before the call (issue #3043).
    let before = request.workspace.clone();
    let (outcome, path) =
        authorized_call(ctx, run, progress, slot, tree.mode, route, &mut request).await?;
    let called = (request.step, request.call.id.clone(), before);
    // A reconcile gets the request that the workflow dispatched last, with
    // its connect waits (issue #3023).
    let outcome = if reconciles(tree.mode) {
        let dispatched = Settled { request, capture };
        settle_call(ctx, task, tree, slot, dispatched, outcome, path).await?
    } else {
        outcome
    };
    if let Some(call) = shadow {
        note_shadow(tree, slot, call, &outcome, path);
    }
    tree.accepted = held.and_then(|(class, bound)| accepted(slot, class, bound, &outcome, path));
    note_entry(tree, progress, slot, called, &outcome);
    Ok((outcome, path))
}

/// Whether a capture bound a precondition that a target can enforce: an
/// `IfMatch` or an `IfAbsent` (V23, issue #3052).
const fn binds(precondition: Option<&Precondition>) -> bool {
    matches!(
        precondition,
        Some(Precondition::IfMatch { .. } | Precondition::IfAbsent { .. })
    )
}

/// The class that pivot accounting accepts for the captured call at
/// `slot`, or `None` with no recorded bound (V23, issue #3052).
///
/// `class` is the class of the capture, and `bound` holds when the capture
/// bound a precondition. The target enforced it only when the call ran and
/// echoed it. A missing echo counts a violation on the outcome, and the
/// class then stays at the bound.
fn accepted(
    slot: Slot<'_>,
    class: Reversibility,
    bound: bool,
    outcome: &ToolOutcome,
    path: Path,
) -> Option<Reversibility> {
    let recorded = slot.bound?.class.as_ref()?.class;
    let echoed = !outcome.violations.contains(&Violation::PreconditionEcho);
    let enforced = bound && path == Path::Ran && echoed;
    Some(kernel::accepted_class(recorded, class, enforced))
}

/// Add the call at `slot` to the registry of `tree` (issues #3041 and
/// #3043).
///
/// A recorded token adds one entry. So does a call that moved the
/// workspace head. `called` holds the step and the id of the call, and the
/// mount of its request, which records the head before the call. That head
/// is the before-image of the workspace token. Only a run that passed the
/// phase 3 patch under `Enforce` adds an entry (issue #3052).
fn note_entry(
    tree: &mut Tree,
    progress: &Progress,
    slot: Slot<'_>,
    called: (u32, String, Option<WorkspaceMount>),
    outcome: &ToolOutcome,
) {
    if !tree.mode.acts() {
        return;
    }
    let (step, call_id, before) = called;
    let link = workspace_link(before.as_ref(), progress.workspace.as_ref());
    let undo = (outcome.undo.as_deref(), link);
    let unit = tree.unit.seq;
    tree.registry
        .note((slot.round, slot.position), &call_id, step, unit, undo);
}

/// Book the follow-up of the `schedule_followup` call `call`. The
/// booking keeps the earlier one as its before-image (issue #3044).
fn book_followup(
    settings: &Followups,
    cap: u64,
    progress: &mut Progress,
    tree: &mut Tree,
    slot: Slot<'_>,
    call: &ToolCall,
) -> ToolOutcome {
    let planned = followup::plan(
        &call.arguments,
        settings,
        progress.chain,
        progress.followup.is_some(),
        progress.final_turn_rules,
        cap,
    );
    match planned {
        Ok(planned) => {
            let outcome = ToolOutcome::ok(
                serde_json::json!({
                    "scheduled": true,
                    "in_minutes": planned.delay_secs / 60,
                })
                .to_string(),
            );
            let before = progress.followup.replace(planned);
            note_held(tree, progress, slot, &call.id, Held::Followup(before));
            outcome
        }
        Err(reason) => ToolOutcome::error(&reason),
    }
}

/// Apply the state memory edit `call` to the blocks of `progress` (issue
/// #2273). Only a run that passed the phase 3 patch under `Enforce` keeps
/// the blocks from before the edit as its before-image (issues #3044 and
/// #3052).
fn edit_state_memory(
    progress: &mut Progress,
    tree: &mut Tree,
    slot: Slot<'_>,
    call: &ToolCall,
) -> ToolOutcome {
    let Some(blocks) = progress.memory.as_mut() else {
        return ToolOutcome::error("the memory is not in this run");
    };
    let before = tree.mode.acts().then(|| blocks.clone());
    let outcome = state_memory_edit(blocks, call, &tree.exercised);
    if let Some(before) = before.filter(|_| !outcome.is_error) {
        note_held(tree, progress, slot, &call.id, Held::Memory(before));
    }
    outcome
}

/// Add the `Clean` built-in call `call_id` at `slot`, whose state the
/// harness holds as `before`, to the registry of `tree` (issue #3044).
///
/// The entry goes at the end, in the current unit. Only a run that passed
/// the phase 3 patch under `Enforce` adds an entry (issue #3052). Nothing
/// is recorded: replay runs the same call again, so it rebuilds the same
/// before-image.
fn note_held(tree: &mut Tree, progress: &Progress, slot: Slot<'_>, call_id: &str, before: Held) {
    let at = (tree.unit.seq, usize::MAX);
    note_held_at(tree, progress, slot, call_id, (before, at));
}

/// [`note_held`] in the unit and at the registry index of `at` (issue
/// #3044). An inline delegation passes the unit and the registry length
/// from before its child ran.
fn note_held_at(
    tree: &mut Tree,
    progress: &Progress,
    slot: Slot<'_>,
    call_id: &str,
    (before, (unit, index)): (Held, (u32, usize)),
) {
    if !tree.mode.acts() {
        return;
    }
    let step = progress.step_base.saturating_add(slot.step);
    let held = HeldUndo {
        owner: progress.run_id.clone(),
        before,
    };
    tree.registry.note_held(
        (slot.round, slot.position),
        call_id,
        step,
        unit,
        (held, index),
    );
}

/// The workspace link of a call: the head before it and the head after
/// it, when the call moved the head (issue #3043). A run with no
/// workspace, and a call that left the head, give `None`.
fn workspace_link(
    before: Option<&WorkspaceMount>,
    after: Option<&WorkspaceMount>,
) -> Option<WorkspaceLink> {
    let (Some(before), Some(post)) = (before, after.and_then(|mount| mount.head.as_ref())) else {
        return None;
    };
    (before.head.as_ref() != Some(post)).then(|| WorkspaceLink {
        before: before.head.clone(),
        post: post.clone(),
    })
}

/// The tool-call request of `call` at `slot`, before the skill lookup.
///
/// The request carries the class bound of the call under the mode of the
/// tree. A run that did not pass a phase patch keeps its old request
/// bytes.
fn tool_request(
    run: Run<'_>,
    progress: &Progress,
    tree: &Tree,
    slot: Slot<'_>,
    call: ToolCall,
) -> ToolCallRequest {
    // A memory note keeps the labels of the tree (issue #2272).
    let flow_labels = if call.name == MEMORY_TOOL {
        tree.exercised.clone()
    } else {
        BTreeSet::new()
    };
    ToolCallRequest {
        run_id: progress.run_id.clone(),
        session_id: run.task.session_id.clone(),
        step: progress.step_base.saturating_add(slot.step),
        call,
        memory_scope: run.task.memory_tool_scope(),
        read_only: run.task.read_only,
        allowed_tools: run.allowed_tools(),
        labels: slot.labels.cloned(),
        flow_labels,
        workspace: progress.workspace.clone(),
        skill: None,
        allowed_effects: run.task.allowed_effects.clone(),
        probe_effects: run.task.probe.map(crate::types::Probe::effects),
        principal: run.task.principal.clone(),
        authorization_waits: 0,
        rev: rev_call(tree.mode, slot.class, speculative(run.task)),
        // A run that did not pass the phase 2 patch keeps its old request
        // bytes. A strict replay of its history then still matches (issue
        // #3021). The patch passes only when the mode is not `Off`.
        approval: slot
            .approval
            .filter(|_| tree.mode.unknown_outcome)
            .map(str::to_owned),
        precondition: None,
        undo_intent: None,
        entry_digest: None,
    }
}

/// Settle the outcome of a dispatched call in a run that may reconcile.
///
/// A call that ran settles its unknown outcome (issue #3023). An
/// interrupted call is never reconcilable, because its tool can still be
/// running, so it skips the reconcile (P4, issue #3027). Each of the two
/// then adds its entry to the pending state (issue #3024). Any other path
/// keeps its outcome.
///
/// # Errors
///
/// Returns an engine error that is not a failed reconcile, such as a
/// cancel.
async fn settle_call(
    ctx: &WorkflowContext,
    task: &AgentTask,
    tree: &mut Tree,
    slot: Slot<'_>,
    dispatched: Settled,
    outcome: ToolOutcome,
    path: Path,
) -> Result<ToolOutcome, String> {
    if !matches!(path, Path::Ran | Path::Interrupted) {
        return Ok(outcome);
    }
    let call = Called::of(&dispatched.request);
    let outcome = if path == Path::Ran {
        settle_unknown(ctx, task, tree.mode, dispatched, outcome).await?
    } else {
        outcome
    };
    let held = !tree.unresolved.is_empty();
    note_unresolved(tree, slot, call, &outcome);
    mark_unresolved(ctx, held, &tree.unresolved);
    Ok(outcome)
}

/// Keep the search attribute [`UNKNOWN_OUTCOME_ATTR`] in step with the
/// pending map of a tree (issue #3026).
///
/// `held` says whether the map held a tool before the change. The workflow
/// writes the attribute only when that changes. It sets it when the map
/// gains its first tool, and removes it when the map becomes empty. An
/// overflow flag or an ask-once state keeps a tool in the map, so it keeps
/// the attribute.
///
/// The upsert appends no event, and replay sends none. So a run that never
/// holds an entry records the same bytes as before. A failure writes a
/// warning and never fails the run.
fn mark_unresolved(ctx: &WorkflowContext, held: bool, map: &Unresolveds) {
    let value = pending::marker(map);
    if held == value.is_some() {
        return;
    }
    let mark = [(UNKNOWN_OUTCOME_ATTR.to_owned(), value)];
    if let Err(err) = ctx.upsert_search_attrs(mark) {
        tracing::warn!(error = %err, "the unknown outcome mark was not set");
    }
}

/// The request that the workflow dispatched last, with the recorded
/// capture of the call (issue #3042).
struct Settled {
    /// The request of the call.
    request: ToolCallRequest,
    /// The recorded capture. Only a run that passed the phase 3 patch has
    /// one.
    capture: Option<Classified>,
}

/// The facts of a dispatched call that its pending entry keeps.
struct Called {
    /// The name of the tool.
    tool: String,
    /// The id of the call.
    id: String,
    /// The step of the call in its run.
    step: u32,
}

impl Called {
    /// The facts of the call that `request` dispatches.
    fn of(request: &ToolCallRequest) -> Self {
        Self {
            tool: request.call.name.clone(),
            id: request.call.id.clone(),
            step: request.step,
        }
    }
}

/// The pending entry of a dispatched call, with the kind that the workflow
/// read. `None` when the run did not pass the phase 2 patch.
///
/// A kind that the workflow derived has no facts, so its cause is
/// `ToolError`. That outcome is an error of a tool that may have acted.
fn unresolved_entry(
    mode: RevRun,
    slot: Slot<'_>,
    call: Called,
    outcome: &ToolOutcome,
) -> Option<(String, OutcomeKind, Unresolved)> {
    let read = read_kind(mode, outcome)?;
    let cause = read
        .unknown
        .map_or(UnknownCause::ToolError, |unknown| unknown.cause);
    let entry = Unresolved {
        signal: reconcile_signal(slot.round, slot.position, &call.id),
        step: call.step,
        call_id: call.id,
        cause,
    };
    Some((call.tool, read.kind, entry))
}

/// Add the outcome of a dispatched call to the shadow pending set of a
/// `Shadow` run (issue #3028).
///
/// The set reads the same paths as the pending state of `Enforce`: a call
/// that ran and an interrupted call. It folds an `Unknown` kind as
/// `Enforce` would. It never gates and sets no search attribute.
fn note_shadow(tree: &mut Tree, slot: Slot<'_>, call: Called, outcome: &ToolOutcome, path: Path) {
    if !matches!(path, Path::Ran | Path::Interrupted) {
        return;
    }
    if let Some((tool, kind, entry)) = unresolved_entry(tree.mode, slot, call, outcome) {
        pending::note_shadow(&mut tree.shadow_pending, &tool, kind, entry);
    }
}

/// Count an outcome that the unit fold reads as `Unknown`, by its cause
/// (issue #3028).
///
/// Only a run that passed the phase 2 patch reads a kind, so any other
/// run counts nothing. Under `Enforce` the fold reads the outcome after
/// any reconcile, so a call that the reconcile resolved counts nothing.
/// A derived `Unknown`, or one with no facts, counts as `tool_error`, as
/// its pending entry does.
fn count_unknown(mode: RevRun, reached: &Reached<'_>, rev: &mut RevCounters) {
    let outcome = match reached {
        Reached::Ran(outcome) | Reached::Interrupted(outcome) | Reached::Own(outcome) => outcome,
        // A sent call reads only a recorded kind: a failed sweep.
        Reached::Sent(outcome) if sent_unknown(mode, outcome) => outcome,
        Reached::Sent(_) | Reached::NotRun | Reached::Asked => return,
    };
    let Some(read) = read_kind(mode, outcome) else {
        return;
    };
    if read.kind == OutcomeKind::Unknown {
        let cause = read
            .unknown
            .map_or(UnknownCause::ToolError, |unknown| unknown.cause);
        rev.unknown.add(cause);
    }
}

/// Add the merged outcome of a dispatched call to the pending state of its
/// tool (issue #3024).
///
/// The workflow reads the kind with [`read_kind`]. Only a kind that stays
/// `Unknown` under `Enforce` adds an entry. A kind that the workflow
/// derived has no facts, so its cause is `ToolError`. That outcome is an
/// error of a tool that may have acted.
fn note_unresolved(tree: &mut Tree, slot: Slot<'_>, call: Called, outcome: &ToolOutcome) {
    if let Some((tool, kind, entry)) = unresolved_entry(tree.mode, slot, call, outcome) {
        pending::note(&mut tree.unresolved, &tool, kind, tree.mode.mode, entry);
    }
}

/// Whether the calls of a run of `mode` reconcile an unknown outcome:
/// under `Enforce` and the phase 2 patch only (issue #3023). Only such a
/// run reads and writes the pending state (issues #3024 and #3025).
pub(crate) const fn reconciles(mode: RevRun) -> bool {
    matches!(mode.mode, RevMode::Enforce) && mode.unknown_outcome
}

/// Whether a run of `mode` folds the shadow pending set: under `Shadow`
/// and the phase 2 patch only (issue #3028).
const fn shadows(mode: RevRun) -> bool {
    matches!(mode.mode, RevMode::Shadow) && mode.unknown_outcome
}

/// The one result of a call whose recorded outcome is `Unknown` (issue
/// #3023).
///
/// A reconcilable call runs `agent_tool_reconcile` inline, in the slot of
/// the call. The kernel merges its answer (V15). A call that is not
/// reconcilable stays unresolved. Any other outcome, a kind that the
/// workflow derived included, keeps its bytes.
///
/// # Errors
///
/// Returns an engine error that is not a failed reconcile, such as a
/// cancel.
async fn settle_unknown(
    ctx: &WorkflowContext,
    task: &AgentTask,
    mode: RevRun,
    dispatched: Settled,
    outcome: ToolOutcome,
) -> Result<ToolOutcome, String> {
    let Some(read) = read_kind(mode, &outcome) else {
        return Ok(outcome);
    };
    if read.kind != OutcomeKind::Unknown || read.derived {
        return Ok(outcome);
    }
    let Settled { request, capture } = dispatched;
    let tool = request.call.name.clone();
    let (answer, undo) = match read.unknown.filter(|unknown| unknown.reconcilable) {
        Some(unknown) => {
            // A phase 3 request carries the recorded capture. Any other
            // request keeps its phase 2 bytes (issue #3042).
            let request = ReconcileRequest::new(request, unknown);
            let request = match capture {
                Some(capture) => request.with_capture(capture),
                None => request,
            };
            reconcile_call(ctx, request).await?
        }
        None => (Found::Unresolved, None),
    };
    let max = max_tool_result_bytes(task.request_cap());
    let mut merged = merged(outcome, answer, &tool, max);
    // Only a result that the `IfPresent` rule proved present keeps a token
    // (V19). Any other result has none, so the call is P.
    merged.undo = undo;
    Ok(merged)
}

/// Run one `agent_tool_reconcile` activity and read its answer (issue
/// #3023).
///
/// An input over the caps, an activity error, a timeout and an undecodable
/// result each read as unresolved. None of them fails the run (R10).
///
/// # Errors
///
/// Returns an engine error that is not a failed reconcile, such as a
/// cancel.
async fn reconcile_call(
    ctx: &WorkflowContext,
    request: ReconcileRequest,
) -> Result<(Found, Option<Box<UndoToken>>), String> {
    let input = serde_json::to_value(&request).map_err(|err| err.to_string())?;
    let name = agent_tool_reconcile_info().name;
    let fits = ctx
        .side_effect(RECONCILE_FITS, || ctx.activity_input_fits(name, &input))
        .map_err(|err| err.to_string())?;
    if !fits {
        return Ok((Found::Unresolved, None));
    }
    match ctx
        .execute_activity::<_, serde_json::Value>(&agent_tool_reconcile_info(), input)
        .await
    {
        Ok(result) => Ok(found_with_undo(result)),
        Err(
            HarvestError::ActivityFailed { .. }
            | HarvestError::Timeout { .. }
            | HarvestError::PayloadTooLarge { .. }
            | HarvestError::PayloadTooDeep { .. },
        ) => Ok((Found::Unresolved, None)),
        Err(other) => Err(other.to_string()),
    }
}

/// Adds the note of a live undo to the transcript before a turn.
///
/// A run that passed the phase 3 patch reads the undo signal of each entry
/// of its registry before a turn (issue #3041). The note of an undo then
/// reaches the model in this turn. An empty registry reads no signal, so a
/// run with no token records nothing new. A `Shadow` run keeps no registry
/// and reads no signal, so its undo never acts (issue #3052).
///
/// # Errors
///
/// Returns the error of [`live_undo`].
async fn add_undo_note(
    ctx: &WorkflowContext,
    waits: UndoWaits,
    progress: &mut Progress,
    tree: &mut Tree,
) -> Result<(), String> {
    if tree.mode.acts()
        && !tree.registry.is_empty()
        && let Some(note) = live_undo(ctx, tree, progress, waits).await?
    {
        progress
            .messages
            .push(ChatMessage::text(ChatRole::User, note));
    }
    Ok(())
}

/// Read the undo signal of each entry of the registry of `tree`, then undo
/// the suffix back to the oldest named step (issue #3041).
///
/// Returns the fixed-text note for the model, or `None` when no request
/// arrived. Several requests in one read take the oldest named step, so
/// their suffix covers each of them. A payload that does not decode as an
/// [`UndoRequest`] undoes nothing. The note never holds the requester.
///
/// The registry of a durable op also holds the undo names of the workspace
/// tokens that an earlier `retain` ended (issue #3043). An undo of one of
/// them gets `Expired`, and nothing moves.
///
/// # Errors
///
/// Returns the engine error of a failed drain or of a cancel.
async fn live_undo(
    ctx: &WorkflowContext,
    tree: &mut Tree,
    progress: &mut Progress,
    waits: UndoWaits,
) -> Result<Option<String>, String> {
    let mut asked = Vec::new();
    for (index, name) in tree.registry.names() {
        if undo_asked(ctx, &name)? {
            asked.push(index);
        }
    }
    let mut expired = Vec::new();
    for name in tree.registry.expired().to_vec() {
        if undo_asked(ctx, &name)? {
            expired.extend(Registry::expired_line(&name));
        }
    }
    // A name in a committed unit gets its own refusal. It never refuses
    // the names of the open unit (V22).
    let (named, committed) = tree.registry.anchor(&asked, &tree.unit);
    let refused: Vec<NoteLine> = committed
        .into_iter()
        .filter_map(|index| tree.registry.entry(index))
        .map(|entry| NoteLine::of(entry, CompensationStatus::refused(UNIT_COMMITTED)))
        .collect();
    let (mut lines, stopped) = match named {
        Some(named) => compensate_suffix(ctx, tree, progress, named, waits).await?,
        None if expired.is_empty() && refused.is_empty() => return Ok(None),
        None => (Vec::new(), false),
    };
    lines.extend(refused);
    lines.extend(expired);
    Ok(Some(undo_note(&lines, stopped)))
}

/// Drain the undo signal `name`. Returns whether a request that decodes
/// arrived.
///
/// # Errors
///
/// Returns the engine error of a failed drain.
fn undo_asked(ctx: &WorkflowContext, name: &str) -> Result<bool, String> {
    let mut asked = false;
    for payload in ctx.drain_signals_raw(name).map_err(|err| err.to_string())? {
        if serde_json::from_value::<UndoRequest>(payload).is_ok() {
            asked = true;
        } else {
            tracing::warn!(signal = %name, "an undo payload that does not decode undoes nothing");
        }
    }
    Ok(asked)
}

/// Compensate each open token of `tree` at a probe end or a fork end
/// (issue #3041). The suffix runs back to the oldest open token of the
/// open unit. A token of a committed unit keeps its effect.
///
/// # Errors
///
/// Returns the engine error of a cancel.
async fn end_compensation(
    ctx: &WorkflowContext,
    tree: &mut Tree,
    progress: &mut Progress,
    waits: UndoWaits,
) -> Result<(), String> {
    // A committed unit admits no backward undo, so the suffix starts in the
    // open unit (V22).
    let Some(oldest) = tree.registry.oldest_open_in(&tree.unit) else {
        return Ok(());
    };
    let (lines, _) = compensate_suffix(ctx, tree, progress, oldest, waits).await?;
    for line in &lines {
        tracing::info!(
            call = %line.call_id,
            status = ?line.status,
            "the end of a speculative run compensated a call"
        );
    }
    Ok(())
}

/// Run the queued readbacks of `tree` at the end of a run, and record the
/// status of each one in its registry.
///
/// # Errors
///
/// Returns the engine error of the timer or of a cancel.
async fn end_readbacks(ctx: &WorkflowContext, tree: &mut Tree, run_id: &str) -> Result<(), String> {
    let due = DueReadbacks::take(tree, run_id);
    for (index, status) in readbacks(ctx, &due).await? {
        tree.registry.record_readback(index, &status);
    }
    Ok(())
}

/// The readbacks that the registry of a tree queued, taken out of it.
///
/// A durable op takes them before its tree folds, because the fold drops
/// the queue. The op runs them after its reply and its delivery, before
/// the snapshot of its state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DueReadbacks {
    /// The run id of the first take. It names the timer.
    run_id: String,
    /// The registry index and the entry of each readback, in queue order.
    due: Vec<(usize, RegistryEntry)>,
}

impl DueReadbacks {
    /// Take the queued readbacks of `tree`, the tree of the run `run_id`.
    ///
    /// Only a tree that acts gives a readback: `Enforce` with the phase 3
    /// patch.
    pub(crate) fn take(tree: &mut Tree, run_id: &str) -> Self {
        if !tree.mode.acts() || !tree.registry.readback_due() {
            return Self::default();
        }
        let due = tree
            .registry
            .take_readbacks()
            .into_iter()
            .filter_map(|index| Some((index, tree.registry.entry(index)?.clone())))
            .collect();
        Self {
            run_id: run_id.to_owned(),
            due,
        }
    }

    /// Add the readbacks of `other` after these. An empty set takes the run
    /// id of `other`.
    pub(crate) fn append(&mut self, mut other: Self) {
        if self.due.is_empty() {
            self.run_id = std::mem::take(&mut other.run_id);
        }
        self.due.append(&mut other.due);
    }
}

/// Run each readback of `due` (issue #3042).
///
/// A `NotLanded` of a token with no remote fence proves nothing for good,
/// because a late forward can still land. The workflow waits one durable
/// timer of [`READBACK_SECS`], then runs `agent_tool_compensate` again for
/// each queued entry. The tool reads the target again. A late landing is
/// compensated. Any status that is not a success escalates: the run logs it
/// as a warning for a person.
///
/// An empty set starts no timer. Returns the registry index and the status
/// of each readback. The fold of the token does not change, so no pass
/// compensates it again.
///
/// # Errors
///
/// Returns the engine error of the timer or of a cancel.
pub(crate) async fn readbacks(
    ctx: &WorkflowContext,
    due: &DueReadbacks,
) -> Result<Vec<(usize, CompensationStatus)>, String> {
    if due.due.is_empty() {
        return Ok(Vec::new());
    }
    ctx.timer(&format!("{READBACK_TIMER}:{}", due.run_id), READBACK_SECS)
        .await
        .map_err(|err| err.to_string())?;
    let root = ctx.execution_id().to_string();
    let mut settled = Vec::with_capacity(due.due.len());
    for (index, entry) in &due.due {
        let status = compensate_entry(ctx, &root, entry).await?;
        if kernel::compensated(status.kernel()) {
            tracing::info!(call = %entry.call_id, status = ?status, "a readback settled a call");
        } else {
            tracing::warn!(
                call = %entry.call_id,
                status = ?status,
                "a readback needs a person: a late landing may stay"
            );
        }
        settled.push((*index, status));
    }
    Ok(settled)
}

/// Run the newest-first pass of an undo back to the entry at `named` (V22,
/// issue #3041).
///
/// [`Registry::plan`] refuses the whole undo after a pivot. Otherwise the
/// pass reads the suffix newest first:
///
/// - a settled token runs no compensate again (V20). Its recorded status
///   stands;
/// - a token with no bound gives `Expired` and runs nothing (V21);
/// - each other token runs one `agent_tool_compensate` activity. Its input
///   holds refs only, with this execution as the root.
///
/// A step with a workspace link walks down the head chain with a
/// [`HeadWalk`] (issue #3043). Its link must end at the head that the walk
/// expects, or the step gets [`NOT_TAIL`] and runs nothing. A link alone
/// gives `Restored`. A step with a token as well restores its link only
/// when its inverse succeeds. After the pass the head moves once, to the
/// head before the oldest restored link. No activity runs for it, because
/// history is the fence of the workspace: the drained signal and the
/// recorded results rebuild the move on replay.
///
/// A step with a harness-held undo puts the state of `progress` back to
/// its before-image (issue #3044). No activity runs for it either.
///
/// The pass stops at the first status that is not a success. Returns the
/// line of each step that the pass reached, newest first, and whether it
/// stopped before the end of the suffix.
///
/// # Errors
///
/// Returns the engine error of a cancel.
async fn compensate_suffix(
    ctx: &WorkflowContext,
    tree: &mut Tree,
    progress: &mut Progress,
    named: usize,
    waits: UndoWaits,
) -> Result<(Vec<NoteLine>, bool), String> {
    let steps = match tree.registry.plan(named, &tree.unit) {
        Plan::Steps(steps) => steps,
        Plan::Refused(status) => {
            let lines = tree
                .registry
                .entry(named)
                .map(|entry| NoteLine::of(entry, status))
                .into_iter()
                .collect();
            return Ok((lines, false));
        }
    };
    let root = ctx.execution_id().to_string();
    let total = steps.len();
    let mut lines = Vec::with_capacity(total);
    let mut pass = Pass::Running;
    let head = progress
        .workspace
        .as_ref()
        .and_then(|mount| mount.head.clone());
    let mut walk = HeadWalk::new(head);
    for index in steps {
        if !kernel::pass_runs(pass) {
            break;
        }
        let Some(entry) = tree.registry.entry(index).cloned() else {
            continue;
        };
        let status = if let Some(settled) = tree.registry.settled(index) {
            settled
        } else {
            let status =
                suffix_step(ctx, &root, &entry, (&mut walk, &mut *progress), waits).await?;
            tree.registry.record(index, &status);
            status
        };
        pass = kernel::pass_step(pass, status.kernel());
        lines.push(NoteLine::of(&entry, status));
    }
    // One head move for the whole suffix (issue #3043).
    if let Some(mount) = progress.workspace.as_mut()
        && walk.moved()
    {
        mount.head = walk.into_head();
    }
    let stopped = !kernel::pass_runs(pass) && lines.len() < total;
    Ok((lines, stopped))
}

/// The status of one open step of a pass, and its link on `walk` (issue
/// #3043).
///
/// A link that does not end at the head that the walk expects gives
/// [`NOT_TAIL`], and no inverse runs. A token runs its inverse, or gives
/// `Expired` with no bound. A link alone gives `Restored`. A link is
/// restored only when the status of the step is a success.
///
/// # Errors
///
/// Returns the engine error of a cancel.
async fn suffix_step(
    ctx: &WorkflowContext,
    root: &str,
    entry: &RegistryEntry,
    (walk, progress): (&mut HeadWalk, &mut Progress),
    waits: UndoWaits,
) -> Result<CompensationStatus, String> {
    if let Some(link) = &entry.link
        && !walk.admits(link)
    {
        return Ok(CompensationStatus::refused(NOT_TAIL));
    }
    // A harness-held undo restores workflow state, with no activity
    // (issue #3044).
    if let Some(held) = &entry.held {
        return Ok(restore_held(progress, held));
    }
    let status = match (entry.token, entry.bounded) {
        (true, true) => compensate_waiting(ctx, root, entry, waits, progress).await?,
        (true, false) => CompensationStatus::Expired,
        (false, _) => CompensationStatus::Restored,
    };
    if let Some(link) = &entry.link
        && kernel::compensated(status.kernel())
    {
        walk.restore(link);
    }
    Ok(status)
}

/// Restore the state that a `Clean` built-in changed to its before-image
/// `held` (issue #3044).
///
/// - The state of an inline child ended with the child. So an entry of
///   another run is `AlreadyRestored`, and nothing changes. A child reads
///   only its own entries, so this run never holds the state of a live
///   parent.
/// - A state that already equals its before-image is `AlreadyRestored`.
/// - Any other state takes its before-image and is `Restored`.
/// - An inline delegation holds no state. The entries of its child come
///   after it, so the pass undid them first. It is `Restored`.
///
/// The restore is no event. The drained signal and the recorded calls
/// rebuild it on replay, as for the head move of a workspace undo.
fn restore_held(progress: &mut Progress, held: &HeldUndo) -> CompensationStatus {
    if held.owner != progress.run_id {
        return CompensationStatus::AlreadyRestored;
    }
    let changed = match &held.before {
        Held::Followup(before) => put_back(&mut progress.followup, before),
        Held::Notes(before) => put_back(&mut progress.reset.notes, before),
        Held::Memory(before) => progress
            .memory
            .as_mut()
            .is_some_and(|blocks| put_back(blocks, before)),
        Held::Delegate => true,
    };
    if changed {
        CompensationStatus::Restored
    } else {
        CompensationStatus::AlreadyRestored
    }
}

/// Set `state` to `before`. Returns whether the state changed.
fn put_back<T: Clone + PartialEq>(state: &mut T, before: &T) -> bool {
    if state == before {
        return false;
    }
    state.clone_from(before);
    true
}

/// Run one `agent_tool_compensate` activity for `entry` in the tree of
/// `root` and read its status (issue #3041).
///
/// A failed, timed-out or unscheduled activity, and a result that does not
/// decode, read as `InDoubt`. The inverse may have landed, so the token
/// settles and no compensate runs again.
///
/// # Errors
///
/// Returns an engine error that is not a failed activity, such as a cancel.
async fn compensate_entry(
    ctx: &WorkflowContext,
    root: &str,
    entry: &RegistryEntry,
) -> Result<CompensationStatus, String> {
    let request = CompensateRequest::new(root, CallRef::new(root, entry.step, &entry.call_id));
    Ok(run_compensate(ctx, request).await?.status)
}

/// Run one `agent_tool_compensate` activity for `request` and read its
/// result (issue #3041).
///
/// A failed, timed-out or unscheduled activity, and a result that does not
/// decode, read as `InDoubt`, and never as parked.
///
/// # Errors
///
/// Returns an engine error that is not a failed activity, such as a cancel.
async fn run_compensate(
    ctx: &WorkflowContext,
    request: CompensateRequest,
) -> Result<Compensated, String> {
    let in_doubt = Compensated::new(CompensationStatus::InDoubt);
    match ctx
        .execute_activity::<_, serde_json::Value>(&agent_tool_compensate_info(), request)
        .await
    {
        Ok(result) => Ok(serde_json::from_value::<Compensated>(result).unwrap_or(in_doubt)),
        Err(
            HarvestError::ActivityFailed { .. }
            | HarvestError::Timeout { .. }
            | HarvestError::PayloadTooLarge { .. }
            | HarvestError::PayloadTooDeep { .. },
        ) => Ok(in_doubt),
        Err(other) => Err(other.to_string()),
    }
}

/// Whether a live run can wait for a person to connect an account, and
/// how (issue #3050).
#[derive(Debug, Clone, Copy)]
struct UndoWaits {
    /// A person can answer: the run is no probe, and it is not unattended.
    can_wait: bool,
    /// The run is a segment of a durable agent, so an interrupt ends a wait.
    live: bool,
    /// How long one wait lasts, in seconds.
    timeout_secs: u64,
}

impl UndoWaits {
    /// The waits of `run`. They follow the rule of a forward call.
    const fn of(run: Run<'_>) -> Self {
        Self {
            can_wait: run.task.probe.is_none() && !run.task.unattended,
            live: run.live,
            timeout_secs: run.task.authorization_timeout_secs,
        }
    }
}

/// Compensate `entry` in the tree of `root`, and wait for a person when
/// the inverse needs a connected account (issue #3050).
///
/// The inverse runs under the recorded principal of the forward call. When
/// it raises `authorization_required`, a run that `waits` lets wait parks
/// on [`undo_authorization_name`] of the call. The harness sends the
/// notice to the end user of the forward call. `Connected` runs the
/// inverse again on a new activity. The tool asks before it acts, so the
/// re-run never runs an inverse twice (V13). The kernel bounds the waits.
///
/// A run that cannot wait records `NeedsAuthorization`, and so does any
/// other end of a wait. That status leaves the token open. An interrupt
/// of a durable agent ends the wait and marks the op as interrupted.
///
/// # Errors
///
/// Returns an engine error that is not a failed activity, such as a cancel.
async fn compensate_waiting(
    ctx: &WorkflowContext,
    root: &str,
    entry: &RegistryEntry,
    waits: UndoWaits,
    progress: &mut Progress,
) -> Result<CompensationStatus, String> {
    let call = CallRef::new(root, entry.step, &entry.call_id);
    let mut wait = 0;
    loop {
        let parks = authorization::ask_step(wait, waits.can_wait) == AskStep::Wait;
        let park = parks.then(|| UndoPark::new(wait, waits.timeout_secs));
        // The registry queues a readback for an unfenced `NotLanded`, so
        // the harness keeps its remote copies (issue #3042).
        let request = CompensateRequest::new(root, call.clone())
            .with_park(park)
            .with_readback_follows(true);
        let ended = run_compensate(ctx, request).await?;
        if !(ended.parked && parks && authorization_gate(ctx)?) {
            return Ok(ended.status);
        }
        let name = undo_authorization_name(&call, wait);
        let (end, _) = await_answer(ctx, waits.live, &name, waits.timeout_secs).await?;
        if end == WaitEnd::Interrupted {
            progress.interrupted = true;
            return Ok(CompensationStatus::NeedsAuthorization);
        }
        match authorization::resume_step(end) {
            ResumeStep::Retry => wait = wait.saturating_add(1),
            ResumeStep::Refuse => return Ok(CompensationStatus::NeedsAuthorization),
        }
    }
}

/// Run one `agent_tool_capture` activity for `request` and read its result
/// (issue #3036).
///
/// Returns the recorded capture, or the outcome of a refused call. An
/// input over the caps, an activity error, a timeout and an undecodable
/// result each refuse the capture. None of them fails the run, and the
/// call runs nothing. The capture holds a before-image, so the workflow
/// never runs a call whose capture it could not record.
///
/// # Errors
///
/// Returns an engine error that is not a failed capture, such as a cancel.
///
/// # Panics
///
/// Panics on a capture result of a newer binary (hub M7). See
/// [`read_capture`].
async fn capture_call(
    ctx: &WorkflowContext,
    request: &ToolCallRequest,
) -> Result<Result<Classified, ToolOutcome>, String> {
    let input =
        serde_json::to_value(CaptureRequest::new(request.clone())).map_err(|e| e.to_string())?;
    let name = agent_tool_capture_info().name;
    let fits = ctx
        .side_effect(CAPTURE_FITS, || ctx.activity_input_fits(name, &input))
        .map_err(|err| err.to_string())?;
    if !fits {
        return Ok(Err(ToolOutcome::error(&refusal_text(CAPTURE_TOO_LARGE))));
    }
    let code = match ctx
        .execute_activity::<_, serde_json::Value>(&agent_tool_capture_info(), input)
        .await
    {
        Ok(result) => match serde_json::from_value::<Captured>(result) {
            Ok(captured) => match read_capture(captured) {
                Ok(classified) => return Ok(Ok(classified)),
                Err(code) => code,
            },
            Err(_) => CAPTURE_FAILED.to_owned(),
        },
        Err(
            HarvestError::ActivityFailed { .. }
            | HarvestError::Timeout { .. }
            | HarvestError::PayloadTooLarge { .. }
            | HarvestError::PayloadTooDeep { .. },
        ) => CAPTURE_FAILED.to_owned(),
        Err(other) => return Err(other.to_string()),
    };
    Ok(Err(ToolOutcome::error(&refusal_text(&code))))
}

/// Run one tool-call activity. A call that asks for an authorization waits,
/// then runs again (issue #2954). The kernel bounds the runs, so the loop
/// ends.
///
/// Returns the outcome and its path. A call that ends on an authorization
/// ask took [`Path::Asked`], because the tool asks before it acts. Under
/// the phase 2 patch of `mode` a refused or interrupted connect wait is
/// `NoEffect` for the same reason (issue #3027).
///
/// `request` ends as the request of the last dispatch, with its connect
/// waits. A reconcile repeats that request (issue #3023).
#[allow(
    clippy::too_many_arguments,
    reason = "each argument is one input of the dispatch; a struct would only rename them"
)]
async fn authorized_call(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    slot: Slot<'_>,
    mode: RevRun,
    route: Route,
    request: &mut ToolCallRequest,
) -> Result<(ToolOutcome, Path), String> {
    let task = run.task;
    let can_wait = task.probe.is_none() && !task.unattended;
    loop {
        let dispatched = Dispatched { slot, mode, route };
        let (outcome, path) = dispatch(ctx, run, progress, dispatched, request.clone()).await?;
        let Some(asked) = outcome.authorization.clone() else {
            return Ok((outcome, path));
        };
        // A history from before the gate read the outcome as a plain
        // error. Its replay keeps that branch.
        if !authorization_gate(ctx)? {
            return Ok((outcome, Path::Asked));
        }
        let waits = request.authorization_waits;
        if authorization::ask_step(waits, can_wait) == AskStep::Refuse {
            let why = if can_wait {
                format!("the tool still asks after {waits} connect waits")
            } else {
                "this run cannot wait for the user to connect the account".to_owned()
            };
            return Ok((authorization_refused(mode, &asked, &why), Path::Asked));
        }
        let wait = Wait {
            slot,
            waits,
            call: &request.call,
            asked: &asked,
        };
        let (end, why) = await_authorization(ctx, run, progress, wait).await?;
        if end == WaitEnd::Interrupted {
            progress.interrupted = true;
            let outcome = CallEnd::InterruptedAuthorization.outcome(mode);
            return Ok((outcome, Path::Asked));
        }
        match authorization::resume_step(end) {
            ResumeStep::Retry => request.authorization_waits = waits.saturating_add(1),
            ResumeStep::Refuse => {
                return Ok((authorization_refused(mode, &asked, &why), Path::Asked));
            }
        }
    }
}

/// Run one tool-call activity, and adopt the workspace head it made.
///
/// Only a tool that opts in races an interrupt. Any other call runs to its
/// end, because its side effect may be half done. An interrupted call may
/// be half done too, so under the phase 2 patch of `mode` its kind is
/// `Unknown{Interrupted}` (P4, issue #3027).
async fn dispatch(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &mut Progress,
    dispatched: Dispatched<'_>,
    request: ToolCallRequest,
) -> Result<(ToolOutcome, Path), String> {
    let Dispatched { slot, mode, route } = dispatched;
    if run.live && slot.interruptible {
        let winner = ctx
            .race()
            .activity(&route.info(), request)
            .signal(INTERRUPT_SIGNAL)
            .run()
            .await
            .map_err(|e| e.to_string())?;
        if winner.index == 0 {
            let outcome = winner.decode().map_err(|e| e.to_string())?;
            return Ok((adopt_workspace(progress, outcome), Path::Ran));
        }
        progress.interrupted = true;
        return Ok((interrupted_call(mode, slot.class), Path::Interrupted));
    }
    let outcome = call_tool(ctx, route, request).await?;
    Ok((adopt_workspace(progress, outcome), Path::Ran))
}

/// The facts of one dispatch that do not change across its connect waits.
#[derive(Clone, Copy)]
struct Dispatched<'a> {
    /// Where the call sits.
    slot: Slot<'a>,
    /// The mode of the tree.
    mode: RevRun,
    /// The activity that runs the call (issue #3037).
    route: Route,
}

/// The activity that runs one call (issue #3037).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    /// `agent_tool_call`.
    Call,
    /// `agent_tool_effect`: a call with a capture, a precondition or an
    /// undo intent. Only a run that passed the phase 3 patch takes it.
    Effect,
}

impl Route {
    /// The activity of the route.
    fn info(self) -> ActivityInfo {
        match self {
            Self::Call => agent_tool_call_info(),
            Self::Effect => agent_tool_effect_info(),
        }
    }
}

/// One connect wait of one call (issue #2954).
#[derive(Clone, Copy)]
struct Wait<'a> {
    /// Where the call sits.
    slot: Slot<'a>,
    /// The earlier waits of the call.
    waits: u32,
    /// The call that waits.
    call: &'a ToolCall,
    /// What the tool needs.
    asked: &'a AuthorizationRequest,
}

/// Ask the patch gate of the connect wait. See [`AUTHORIZATION_PATCH`].
fn authorization_gate(ctx: &WorkflowContext) -> Result<bool, String> {
    ctx.try_wait_for_signal(AUTHORIZATION_PROBE)
        .map_err(|err| err.to_string())?;
    Ok(ctx.patched(AUTHORIZATION_PATCH))
}

/// The answer of a call that does not run again. The model reads the link.
///
/// The tool asks before it acts, so under the phase 2 patch of `mode` the
/// outcome is `NoEffect` (issue #3027).
fn authorization_refused(mode: RevRun, asked: &AuthorizationRequest, why: &str) -> ToolOutcome {
    let mut outcome = ToolOutcome::error(AUTHORIZATION_REQUIRED);
    outcome.content = asked.refusal(why);
    made::mark(mode, outcome, Made::Refused)
}

/// Send the notice of one connect wait, then wait for the answer.
///
/// Returns how the wait ended, and the text for the model when the call
/// does not run again. The wait races the signal of this wait against a
/// durable deadline. A durable agent also races an interrupt.
async fn await_authorization(
    ctx: &WorkflowContext,
    run: Run<'_>,
    progress: &Progress,
    wait: Wait<'_>,
) -> Result<(WaitEnd, String), String> {
    let task = run.task;
    let name = authorization_signal(
        wait.slot.round,
        wait.slot.position,
        wait.waits,
        &wait.call.id,
    );
    let parked = ParkedAuthorization {
        run_id: RunId::new(progress.run_id.clone()),
        execution_id: ctx.execution_id(),
        agent_id: parked_agent(ctx),
        session_id: task.session_id.clone(),
        principal: task.principal.clone(),
        signal: name.clone(),
        tool: wait.call.name.clone(),
        request: wait.asked.clone(),
        timeout_secs: task.authorization_timeout_secs,
    };
    // A list query finds the run by this mark (issue #2965). The upsert
    // appends no event, so an old history replays unchanged. It goes
    // with the notice in one commit, so a list never misses a noticed wait.
    let mark = [(AUTHORIZATION_ATTR.to_owned(), Some(serde_json::json!(true)))];
    if let Err(err) = ctx.upsert_search_attrs(mark) {
        tracing::warn!(error = %err, "the authorization mark was not set");
    }
    // The result changes nothing. Only an answer ends the wait.
    if authorization_notice_fits(ctx, &parked)? {
        tolerate(
            ctx.execute_activity(&agent_authorization_notice_info(), parked)
                .await,
        )?;
    }
    await_answer(ctx, run.live, &name, task.authorization_timeout_secs).await
}

/// Wait for the answer to the connect wait `name`, for at most
/// `timeout_secs` seconds, and read how the wait ended (issues #2954 and
/// #3050).
///
/// Returns how the wait ended, and the text for the model when the call
/// does not run again. A `live` run, a durable agent, also races an
/// interrupt and shows the status `waiting_authorization`.
pub(crate) async fn await_answer(
    ctx: &WorkflowContext,
    live: bool,
    name: &str,
    timeout_secs: u64,
) -> Result<(WaitEnd, String), String> {
    let timeout = Duration::from_secs(timeout_secs);
    let payload = if live {
        let status = |name: &str| {
            let attrs = [("agent_status".to_owned(), Some(serde_json::json!(name)))];
            if let Err(err) = ctx.upsert_search_attrs(attrs) {
                tracing::warn!(error = %err, "the agent status was not set");
            }
        };
        status("waiting_authorization");
        let winner = ctx
            .race()
            .signal(name)
            .signal(INTERRUPT_SIGNAL)
            .timer(timeout)
            .run()
            .await
            .map_err(|err| err.to_string())?;
        status("running");
        match winner.index {
            0 => Some(winner.value),
            1 => return Ok((WaitEnd::Interrupted, String::new())),
            _ => None,
        }
    } else {
        ctx.receive_signal_timeout(name, timeout)
            .await
            .map_err(|err| err.to_string())?
    };
    Ok(match decode_decision::<AuthorizationAnswer>(payload) {
        Decision::Decided(AuthorizationAnswer::Connected) => (WaitEnd::Connected, String::new()),
        Decision::Decided(AuthorizationAnswer::Declined { reason }) => (
            WaitEnd::Declined,
            format!("the user declined: {}", cut_bytes(reason, REASON_CUT_BYTES)),
        ),
        Decision::Unreadable(why) => (
            WaitEnd::Unreadable,
            format!("the answer was not readable ({why})"),
        ),
        Decision::TimedOut => (
            WaitEnd::TimedOut,
            format!("no answer arrived within {timeout_secs}s"),
        ),
    })
}

/// Record whether the notice input of a connect wait fits the caps. See
/// [`APPROVAL_NOTICE_FITS`].
fn authorization_notice_fits(
    ctx: &WorkflowContext,
    parked: &ParkedAuthorization,
) -> Result<bool, String> {
    let input = serde_json::to_value(parked).map_err(|err| err.to_string())?;
    let name = agent_authorization_notice_info().name;
    ctx.side_effect(AUTHORIZATION_NOTICE_FITS, || {
        ctx.activity_input_fits(name, &input)
    })
    .map_err(|err| err.to_string())
}

/// The durable agent of the run, if any. The workflow id of a durable agent
/// is its agent id. An inline child of the agent runs in the same workflow,
/// so it names the agent too.
fn parked_agent(ctx: &WorkflowContext) -> Option<AgentId> {
    (ctx.workflow_type() == AGENT_WORKFLOW_NAME)
        .then(|| AgentId::parse(ctx.workflow_id()).ok())
        .flatten()
}

/// The bytes that the request cap `cap` leaves for a skill body in
/// `request` (issue #2373). The envelope of the lookup takes a few more
/// bytes. A cap of zero is no cap, so the room is zero too.
fn skill_room(cap: u64, request: &ToolCallRequest) -> u64 {
    /// The JSON around the body: the field name, the tag and the cut mark.
    const LOOKUP_ENVELOPE_BYTES: u64 = 64;
    if cap == 0 {
        return 0;
    }
    // A full request leaves room 1, not 0, so the body never goes uncut.
    cap.saturating_sub(json_len(request))
        .saturating_sub(LOOKUP_ENVELOPE_BYTES)
        .max(1)
}

/// Run one `save_progress` call (issue #2453). The notes live in the
/// workflow, so replay rebuilds them from the recorded call. They keep the
/// flow labels of the tree at the time of the save.
fn save_notes(
    settings: &crate::ContextReset,
    cap: u64,
    progress: &mut Progress,
    tree: &Tree,
    call: &ToolCall,
) -> ToolOutcome {
    match context_reset::notes_of(&call.arguments, settings, cap) {
        Ok(text) => {
            let outcome = ToolOutcome::ok(
                serde_json::json!({"saved": true, "bytes": text.len()}).to_string(),
            );
            progress.reset.notes = Some(ProgressNotes {
                text,
                labels: tree.exercised.clone(),
            });
            outcome
        }
        Err(reason) => ToolOutcome::error(&reason),
    }
}

/// The most runs of one tool call whose workspace store fails (issue
/// #2274).
const WORKSPACE_CALL_RUNS: u32 = 3;

/// Run one tool-call activity.
///
/// The activity itself runs once, so a side effect never runs twice. A
/// failed workspace store is the one exception: the call runs again from
/// the same head, up to [`WORKSPACE_CALL_RUNS`] times. Only a tool that
/// opts into the workspace touches the store, so no other tool runs again.
/// Only a recorded result moves the head, so the snapshot of a failed run
/// never becomes the head.
///
/// A failed open runs again, because the tool never ran. A failed save
/// after the tool ran is an error only for a confined tool (issue #3019).
/// Any other tool may have acted outside the workspace, so the activity
/// returns its output with a not-saved note instead.
async fn call_tool(
    ctx: &WorkflowContext,
    route: Route,
    request: ToolCallRequest,
) -> Result<ToolOutcome, String> {
    let mut runs = 1;
    let info = route.info();
    loop {
        match ctx.execute_activity(&info, request.clone()).await {
            Ok(outcome) => return Ok(outcome),
            Err(err)
                if runs < WORKSPACE_CALL_RUNS
                    && matches!(
                        err.activity_error_type(),
                        Some(
                            crate::harness::WORKSPACE_STORE_FAILED
                                | crate::harness::WORKSPACE_TIMEOUT
                        )
                    ) =>
            {
                runs += 1;
            }
            Err(err) => return Err(err.to_string()),
        }
    }
}

/// Move the workspace head to the snapshot that a recorded call made (issue
/// #2274). Only a recorded result moves it, so the snapshot of a stale
/// attempt never becomes the head.
fn adopt_workspace(progress: &mut Progress, outcome: ToolOutcome) -> ToolOutcome {
    if let (Some(mount), Some(head)) = (progress.workspace.as_mut(), &outcome.workspace) {
        mount.head = Some(head.clone());
    }
    outcome
}

/// Apply one `memory` call to state memory, with the labels of the tree.
///
/// The error text reaches the input of the next model turn, so a strict
/// replay compares it. Before issue #3012 a refused edit had the kind
/// `Tool`, and the text names the kind. So a refused edit keeps the name
/// `Tool`, as the lesson write does.
fn state_memory_edit(
    blocks: &mut [MemoryBlock],
    call: &ToolCall,
    labels: &BTreeSet<String>,
) -> ToolOutcome {
    let edit = serde_json::from_value::<MemoryOp>(call.arguments.clone())
        .map_err(|err| format!("not a valid memory edit: {err}"))
        .and_then(|op| apply_to(blocks, &op, labels).map_err(|err| text_of_before(&err)));
    match edit {
        Ok(block) => ToolOutcome::ok(edit_result(&block).to_string()),
        Err(reason) => ToolOutcome::error(&reason),
    }
}

/// The text of `err` as a build before issue #3012 wrote it: a refusal
/// names the kind `Tool`.
fn text_of_before(err: &crate::error::AgentError) -> String {
    use crate::error::ErrorKind;
    let kind = match err.kind() {
        ErrorKind::Refused => ErrorKind::Tool,
        kind => kind,
    };
    format!("[{kind:?}] {}", err.message())
}

/// The arguments of a `delegate` call, or `None` when they are not exactly
/// `agent` and `task`.
///
/// serde also decodes a struct from a JSON array, so the arguments must be
/// an object to have the named fields.
fn delegate_args(arguments: &serde_json::Value) -> Option<DelegateArgs> {
    arguments
        .is_object()
        .then(|| serde_json::from_value(arguments.clone()).ok())
        .flatten()
}

/// Whether the arguments of a `delegate` call hold the key `sample`,
/// whatever its value. Before the patch gate, such a call never decoded.
fn holds_sample(arguments: &serde_json::Value) -> bool {
    arguments.get("sample").is_some()
}

/// The arguments of a `delegate` call that the workflow runs.
///
/// A call that holds the key `sample` passes the patch gate first, also
/// with a `null` value. A history from before the gate reads `None`, as it
/// did then.
fn sampled_args(ctx: &WorkflowContext, arguments: &serde_json::Value) -> Option<DelegateArgs> {
    if holds_sample(arguments) && !ctx.patched(DELEGATE_SAMPLE_PATCH) {
        return None;
    }
    delegate_args(arguments)
}

/// The units of the nested delegations that ran: one for each delegation,
/// plus its draw units.
fn nested_units(records: &[DelegationRecord]) -> u32 {
    records
        .iter()
        .filter(|record| record.run_id.is_some())
        .fold(0_u32, |units, record| {
            units.saturating_add(1).saturating_add(record.draws)
        })
}

/// Run one `delegate` call: refuse it with a named verdict, or run the peer
/// inline as a sub-agent.
///
/// The child gets the peer prompt, a fresh transcript and the task text. It
/// sees nothing else of the parent. Its model calls and tool calls are
/// activities of this workflow, so replay sends none of them again. Only
/// its final answer returns, as the tool result.
///
/// Returns the outcome and its path. A refusal before any child runs or any
/// message goes out took [`Path::NotRun`]. A durable peer took
/// [`Path::Sent`] once its message went out, and an inline peer took
/// [`Path::Own`].
async fn delegate(
    ctx: &WorkflowContext,
    run: Run<'_>,
    agent: &Member,
    progress: &mut Progress,
    tree: &mut Tree,
    call: &ToolCall,
) -> Result<(ToolOutcome, Path), String> {
    let task = run.task;
    let admitted = sampled_args(ctx, &call.arguments)
        .ok_or((Refusal::InvalidArguments, String::new()))
        .and_then(|args| {
            admit(agent, task, progress, tree, &args.agent)
                .map(|child| (child, args.task, args.sample))
                .map_err(|refusal| (refusal, args.agent))
        });
    let (child, child_input, sample) = match admitted {
        Ok(admitted) => admitted,
        Err((refusal, name)) => {
            let refused = refuse_delegation(agent, tree, refusal, &name);
            return Ok((made::mark(tree.mode, refused, Made::Refused), Path::NotRun));
        }
    };
    let Admitted {
        mandate,
        peer,
        max_total_tokens,
    } = child;
    if peer.agent.is_some() {
        let ask = Ask {
            text: child_input,
            sample,
        };
        return Box::pin(durable_peer(ctx, run, agent, progress, tree, peer, ask)).await;
    }
    // An inline peer is a role, not a kind, so no sampling policy admits
    // its draws.
    if sample.is_some() {
        let refusal = Refusal::StrategyNeedsDurablePeer;
        let refused = refuse_delegation(agent, tree, refusal, &peer.name);
        return Ok((made::mark(tree.mode, refused, Made::Refused), Path::NotRun));
    }
    tree.delegations = tree.delegations.saturating_add(1);
    let run_id = format!("{}:d{}", tree.root, tree.delegations);
    let child_agent = discover(ctx, &mandate).await?;
    let child_task = child_task(task, peer, child_input, mandate, max_total_tokens);
    let mut child = Progress::new(run_id.clone(), Vec::new());
    child.delta = progress.delta;
    let child_run = Run {
        task: &child_task,
        agent: Some(&child_agent),
        live: run.live,
    };
    // The child reads only its own registry entries (issue #3044).
    let parent_floor = tree.registry.enter_child();
    let ended = boxed_run_segment(ctx, child_run, &mut child, tree, &child_task.input).await;
    tree.registry.leave_child(parent_floor);
    // The child counted its own calls in the shared tree. Its fan-out
    // children counted in their reports, and a failed child keeps them.
    progress.merge_rev(Some(&child.delegated_rev));
    // A failed child paid for its turns, so the parent counts them.
    if ended.is_err() {
        progress.usage = progress.usage.saturating_add(child.usage);
        progress.add_cost(child.cost_usd_micros);
    }
    let stop = ended?;
    // An interrupt that ended the child ends the round of the parent too.
    if child.interrupted {
        progress.interrupted = true;
    }
    // The parent counts the whole subtree, as it does for usage.
    let steps = child.steps.saturating_add(child.delegated_steps);
    let tool_calls = child.tool_calls.saturating_add(child.delegated_tool_calls);
    progress.usage = progress.usage.saturating_add(child.usage);
    progress.add_cost(child.cost_usd_micros);
    progress.delegated_steps = progress.delegated_steps.saturating_add(steps);
    progress.delegated_tool_calls = progress.delegated_tool_calls.saturating_add(tool_calls);
    tree.records.push(DelegationRecord {
        chain: child_agent.mandate.chain.clone(),
        run_id: Some(run_id),
        stop: Some(stop),
        refusal: None,
        usage: child.usage,
        steps_used: steps,
        tool_calls,
        resets: child.reset.count,
        answer_truncated: false,
        serial: None,
        draws: 0,
        idempotency_key: None,
    });
    let mut outcome = serde_json::json!({
        "agent": peer.name,
        "stop": stop,
    });
    AnswerRoom::of(ctx, task).put(tree, peer, &mut outcome, &child.last_text);
    let outcome = inline_outcome(tree.mode, outcome.to_string(), stop, child.interrupted);
    Ok((outcome, Path::Own))
}

/// The outcome of an inline delegation whose child ended at `stop`.
///
/// Under the phase 2 patch of `mode` a completed child is `Effect`. Any
/// other end may follow a child call that acted, so it is `Unknown` (issue
/// #3027). The cause is `Interrupted` when an interrupt ended the child.
fn inline_outcome(
    mode: RevRun,
    content: String,
    stop: AgentStop,
    interrupted: bool,
) -> ToolOutcome {
    let completed = stop == AgentStop::Completed;
    let outcome = ToolOutcome {
        content,
        is_error: !completed,
        workspace: None,
        authorization: None,
        class: None,
        residue: Vec::new(),
        irreversible: Vec::new(),
        kind: None,
        unknown: None,
        undo: None,
        violations: Vec::new(),
    };
    let ended = if completed {
        Made::Acted
    } else if interrupted {
        Made::InDoubt(UnknownCause::Interrupted)
    } else {
        Made::InDoubt(UnknownCause::ToolError)
    };
    made::mark(mode, outcome, ended)
}

/// Run one `sweep` call as an `agent_sweep` child (issue #2716).
///
/// A refused call gets an error result, and no child starts. The parent
/// counts the usage and the cost of the sweep tree, and takes the labels of
/// the setting. A sweep that fails in the engine gives an error result, so
/// the run goes on.
///
/// The path is [`Path::NotRun`] for a refusal, which starts no child. A
/// sweep that started its child is one opaque step of the unit, as a sent
/// durable-peer Ask is (issue #3008). Each item carries the mode of the run
/// to its draws. Under `Enforce` each draw only reads, so the sweep is
/// Local.
async fn sweep(
    ctx: &WorkflowContext,
    task: &AgentTask,
    progress: &mut Progress,
    tree: &mut Tree,
    settings: &SweepTool,
    call: &ToolCall,
) -> Result<(ToolOutcome, Path), String> {
    // Under the phase 2 patch a refusal is `NoEffect`, a started sweep is
    // `Effect`, and a failed one is `Unknown` (issue #3027).
    let mode = tree.mode;
    let refused = |reason: &str| {
        let outcome = made::mark(mode, ToolOutcome::error(reason), Made::Refused);
        Ok((outcome, Path::NotRun))
    };
    // A probe runs no child. A draw never gets the tool, so this is a second
    // fence.
    if task.probe.is_some() || task.draw.is_some() {
        return refused("sweep does not run in a probe or a draw");
    }
    let mut planned = match sweep_tool::plan(&call.arguments, settings) {
        Ok(planned) => planned,
        Err(reason) => return refused(&reason),
    };
    // The sweep takes at most the tokens that the parent has left, as a
    // delegated child does. A zero cap would still let an item make one
    // model call, so it starts no child.
    let ceiling = sweep_tool::ceiling(settings, task.max_total_tokens, progress.usage.total());
    if ceiling == 0 {
        return refused("the run has no token left for a sweep");
    }
    planned.input.max_total_tokens = Some(ceiling);
    // Each draw starts with the labels of the parent, as a delegated child
    // does. So a flow rule in a draw sees what the parent read.
    planned.input.flow_labels.clone_from(&tree.exercised);
    // A draw never runs a wider effect than the parent, as a delegated
    // child never does.
    planned.input.read_only = task.read_only;
    planned
        .input
        .allowed_effects
        .clone_from(&task.allowed_effects);
    speculative_sweep(&mut planned.input, tree.mode);
    if crate::bounds::exceeds_activity_input(&planned.input) {
        return refused("the sweep items are too large for one call; split the list");
    }
    let value = serde_json::to_value(&planned.input).map_err(|err| err.to_string())?;
    let ended = ctx
        .spawn_child_workflow_fan_out_collect_raw(vec![(SWEEP_WORKFLOW_NAME.to_owned(), value)])
        .await
        .map_err(|err| err.to_string())?;
    // The labels apply once the child ran, whatever its end. An item can
    // read outside text before a later item fails.
    tree.exercised.extend(settings.flow_labels.iter().cloned());
    let report = ended
        .into_iter()
        .next()
        .unwrap_or_else(|| Err("the sweep returned no result".to_owned()))
        .and_then(|value| {
            serde_json::from_value::<SweepReport>(value).map_err(|err| err.to_string())
        });
    let report = match report {
        Ok(report) => report,
        Err(error) => {
            let error = crate::harness::truncate(&error, MAX_SWEEP_REASON_BYTES);
            let outcome = ToolOutcome::error(&format!("the sweep failed: {error}"));
            let outcome = made::mark(mode, outcome, Made::InDoubt(UnknownCause::ToolError));
            return Ok((outcome, Path::Sent));
        }
    };
    // The labels that the items exercised join the run, as the labels of a
    // delegated child do.
    for row in &report.rows {
        tree.exercised.extend(row.flow_labels.iter().cloned());
    }
    progress.usage = progress.usage.saturating_add(report.totals.usage);
    progress.add_cost(report.totals.cost_usd_micros);
    let verdicts = ctx.patched(SWEEP_ROW_VERDICT_PATCH);
    let result = sweep_tool::result_of(&planned.labels, &report, ceiling, verdicts);
    let content = serde_json::to_string(&result).map_err(|err| err.to_string())?;
    Ok((
        made::mark(mode, ToolOutcome::ok(content), Made::Acted),
        Path::Sent,
    ))
}

/// Give the sweep `input` the speculative rule of a run in `mode` (issue
/// #3008).
///
/// - An opted-in run passes its mode, so each item gives it to its draws.
///   An `Off` run passes none, so the child input keeps its bytes.
/// - Under `Enforce` each draw keeps only the `ReadOnly` effect and is
///   read-only. A worker that predates the speculative rule then still
///   refuses each write. The `sweep` row of `Enforce` is Local on this
///   clamp.
fn speculative_sweep(input: &mut SweepInput, mode: RevRun) {
    input.reversibility = mode.task_value();
    if mode.mode == RevMode::Enforce {
        input.read_only = true;
        let effects = input
            .allowed_effects
            .get_or_insert_with(|| ToolEffect::ALL.into());
        effects.retain(|effect| *effect == ToolEffect::ReadOnly);
    }
}

/// The room for one delegation answer in the next request of the parent
/// (issue #2481).
#[derive(Clone, Copy)]
struct AnswerRoom<'a> {
    ctx: &'a WorkflowContext,
    /// The byte share of one result under the request cap of the parent.
    max_bytes: usize,
}

impl<'a> AnswerRoom<'a> {
    /// The room under the request cap of `task`.
    ///
    /// A tool result gets the same share of its result cap. Without this
    /// cut, an answer over the cap drops whole, and the run ends as
    /// `transcript_full`.
    fn of(ctx: &'a WorkflowContext, task: &AgentTask) -> Self {
        Self {
            ctx,
            max_bytes: max_tool_result_bytes(task.request_cap()),
        }
    }

    /// Put the answer of `peer` into `result`, and report a cut.
    ///
    /// A cut sets `answer_truncated` on the last record of `tree`, which
    /// is the record of this delegation. The operator also gets a warning.
    fn put(self, tree: &mut Tree, peer: &Peer, result: &mut serde_json::Value, answer: &str) {
        if !put_answer(result, peer, answer, self.max_bytes) {
            return;
        }
        if let Some(record) = tree.records.last_mut() {
            record.answer_truncated = true;
        }
        self.ctx.log_warn(&format!(
            "the answer of the peer {:?} is cut: it has {} characters, and the limit is {} characters or {} bytes",
            peer.name,
            answer.chars().count(),
            peer.answer_limit.unwrap_or(usize::MAX),
            self.max_bytes,
        ));
    }
}

/// Put the answer of `peer` into a delegation result (issue #2481).
///
/// It cuts the answer to the character limit of the peer. It also cuts the
/// encoded result to `max_bytes`, as a tool result is cut. The encoded size
/// counts each escape, so the request escape stays inside the share. The
/// `truncated` key tells the parent model whether text dropped. It returns
/// `true` on a cut.
///
/// Put every other key into `result` first, so the cut measures them.
///
/// A peer lookup from before issue #2481 has no limit. Then the result
/// keeps the old cut and the old shape, and the function returns `false`.
/// So that run replays as it ran.
fn put_answer(result: &mut serde_json::Value, peer: &Peer, answer: &str, max_bytes: usize) -> bool {
    let Some(limit) = peer.answer_limit else {
        result["answer"] = truncate(answer, LEGACY_ANSWER_LIMIT).into();
        return false;
    };
    // `false` is the longer flag, so the frame holds for either value.
    result["answer"] = "".into();
    result["truncated"] = false.into();
    let frame = result.to_string().len();
    let (shown, mut cut) = truncate_flagged(answer, limit);
    let shown = if frame.saturating_add(escaped_len(&shown)) <= max_bytes {
        shown
    } else {
        cut = true;
        let room = max_bytes
            .saturating_sub(frame)
            .saturating_sub(escaped_len(TRUNCATED));
        format!("{}{TRUNCATED}", escaped_prefix(answer, limit, room))
    };
    result["answer"] = shown.into();
    result["truncated"] = cut.into();
    cut
}

/// The longest prefix of the first `limit` characters of `text` whose JSON
/// escape fits `room` bytes.
fn escaped_prefix(text: &str, limit: usize, room: usize) -> &str {
    let mut used = 0_usize;
    for (taken, (index, c)) in text.char_indices().enumerate() {
        used = used.saturating_add(escaped_char_len(c));
        if taken >= limit || used > room {
            return &text[..index];
        }
    }
    text
}

/// The bytes of `text` inside a JSON string, without the quotes.
fn escaped_len(text: &str) -> usize {
    text.chars().map(escaped_char_len).sum()
}

/// The bytes of `c` inside a JSON string, as `serde_json` writes it.
const fn escaped_char_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\u{8}' | '\t' | '\n' | '\u{c}' | '\r' => 2,
        '\0'..='\u{1f}' => 6,
        _ => c.len_utf8(),
    }
}

/// Record a refused delegation and answer the model.
fn refuse_delegation(agent: &Member, tree: &mut Tree, refusal: Refusal, name: &str) -> ToolOutcome {
    // The model wrote the name, so a record keeps it only when it is a valid
    // agent name.
    let shown = if valid_name(name) {
        name.to_owned()
    } else {
        INVALID_NAME.to_owned()
    };
    let mut chain = agent.mandate.chain.clone();
    chain.push(shown);
    tree.records.push(DelegationRecord {
        chain,
        run_id: None,
        stop: None,
        refusal: Some(refusal),
        usage: TokenUsage::default(),
        steps_used: 0,
        tool_calls: 0,
        resets: 0,
        answer_truncated: false,
        serial: None,
        draws: 0,
        idempotency_key: None,
    });
    refused(refusal, name)
}

/// One delegation of a fan-out that passed the mandate checks.
struct Sibling<'a> {
    position: usize,
    mandate: Mandate,
    peer: &'a Peer,
    input: String,
}

/// Run a batch of delegations at the same time (issue #2270).
///
/// Each child runs as a child `agent_loop` run, with its own history. One
/// history cannot hold two children that each take many steps. Replay pairs
/// each command with the next recorded event, so two children could swap
/// their results. A child run holds one result for the parent.
///
/// The siblings split the token remainder and the delegation remainder of
/// the tree with [`sibling_cap`], so the batch never spends more than one
/// child could. Each child starts with the labels of the tree. Its labels
/// join the tree when the batch ends.
///
/// A failed child fails the batch. The reports of the other children still
/// join the parent first. The batch returns the first error in input order.
///
/// `bounds` holds the bound of each call, or nothing when the mode is
/// `Off`. With a bound, each sibling that starts counts as one opaque P
/// step of the parent unit (issue #3006). Under `Enforce` the fan-out
/// bound is 1, so no batch runs there.
///
/// Returns one outcome per call, in order.
async fn fan_out(
    ctx: &WorkflowContext,
    run: Run<'_>,
    agent: &Member,
    progress: &mut Progress,
    tree: &mut Tree,
    calls: &[ToolCall],
    bounds: &[Bound],
) -> Result<Vec<ToolOutcome>, String> {
    let task = run.task;
    let mut outcomes: Vec<Option<ToolOutcome>> = vec![None; calls.len()];
    let mut siblings = Vec::new();
    for (position, call) in calls.iter().enumerate() {
        let taken = u32::try_from(siblings.len()).unwrap_or(u32::MAX);
        let used = tree.delegations.saturating_add(taken);
        let admitted = sampled_args(ctx, &call.arguments)
            .ok_or((Refusal::InvalidArguments, String::new()))
            .and_then(|args| {
                // A batch holds inline peers only, and an inline peer runs
                // no strategy.
                let refusal = args
                    .sample
                    .is_some()
                    .then_some(Refusal::StrategyNeedsDurablePeer);
                sibling(agent, used, &args.agent)
                    .and_then(|admitted| refusal.map_or(Ok(admitted), Err))
                    .map(|(mandate, peer)| Sibling {
                        position,
                        mandate,
                        peer,
                        input: args.task,
                    })
                    .map_err(|refusal| (refusal, args.agent))
            });
        match admitted {
            Ok(admitted) => siblings.push(admitted),
            Err((refusal, name)) => {
                outcomes[position] = Some(refuse_delegation(agent, tree, refusal, &name));
            }
        }
    }
    let count = u32::try_from(siblings.len()).unwrap_or(u32::MAX);
    let tokens_left = task
        .max_total_tokens
        .map(|max| max.saturating_sub(progress.usage.total()));
    let delegations_left = agent
        .mandate
        .max_delegations
        .saturating_sub(tree.delegations.saturating_add(count));
    // A child reports its failure, so the parent keeps its usage. The gate
    // runs only when a child starts. Replay reaches it at the same point
    // (issue #2328).
    let report_failure = !siblings.is_empty() && ctx.patched(CHILD_FAILURE_REPORT_PATCH);
    let mut children = Vec::new();
    for (index, sibling) in (0_u32..).zip(siblings) {
        let share = tokens_left.map(|left| sibling_cap(left, count, index));
        let cap = match (share, sibling.peer.max_total_tokens) {
            (Some(share), Some(own)) => Some(share.min(own)),
            (share, own) => share.or(own),
        };
        // A cap of zero would still let the child make one model call.
        if cap == Some(0) {
            let refusal =
                refuse_delegation(agent, tree, Refusal::BudgetExhausted, &sibling.peer.name);
            outcomes[sibling.position] = Some(refusal);
            continue;
        }
        let mut mandate = sibling.mandate;
        // The child run counts its own delegations from zero.
        mandate.max_delegations = sibling_cap(delegations_left, count, index);
        tree.delegations = tree.delegations.saturating_add(1);
        let mut child = child_task(task, sibling.peer, sibling.input, mandate, cap);
        child.run_id_source = RunIdSource::ExecutionId;
        child.report_failure = report_failure;
        child.flow_labels.clone_from(&tree.exercised);
        // The parent waits on the child run, so a send from the child back
        // up the chain is a deadlock. Only a durable agent can get such a
        // send, so only an agent id joins the chain.
        child.waiting.clone_from(&tree.outbox.waiting);
        if crate::agent::AgentId::parse(&tree.outbox.self_id).is_ok() {
            child.waiting.push(tree.outbox.self_id.clone());
        }
        children.push((sibling.position, sibling.peer, child));
    }
    // Each sibling that starts is one opaque P step of the parent unit, in
    // input order (issue #3006). A refused sibling did not run, so it is
    // no step.
    for (position, _, _) in &children {
        if let Some(bound) = bounds.get(*position) {
            tree.unit.opaque(bound.table, &mut tree.rev);
        }
    }
    // The engine fan-out records the children in order and waits for all
    // of them, so the result order never depends on completion order.
    let mut inputs = Vec::with_capacity(children.len());
    for (_, _, child) in &children {
        let input = serde_json::to_value(child).map_err(|err| err.to_string())?;
        inputs.push((WORKFLOW_NAME.to_owned(), input));
    }
    let ended = ctx
        .spawn_child_workflow_fan_out_collect_raw(inputs)
        .await
        .map_err(|err| err.to_string())?;
    // Each sibling ended, so every report joins the parent. The first
    // failure in input order fails the batch.
    let mut failed = None;
    let room = AnswerRoom::of(ctx, task);
    for ((position, peer, child), output) in children.into_iter().zip(ended) {
        match merge_ended(room, progress, tree, peer, child, output) {
            Ok(outcome) => outcomes[position] = Some(outcome),
            Err(err) => {
                failed.get_or_insert(err);
            }
        }
    }
    if let Some(err) = failed {
        return Err(err);
    }
    Ok(outcomes
        .into_iter()
        .map(|outcome| outcome.unwrap_or_else(|| ToolOutcome::error(NOT_RUN_FULL)))
        .collect())
}

/// Merge the end of one fan-out child into the parent.
///
/// A child that reported its failure still joins the parent. Then it counts
/// as a failure like any other (issue #2328).
fn merge_ended(
    room: AnswerRoom<'_>,
    progress: &mut Progress,
    tree: &mut Tree,
    peer: &Peer,
    child: AgentTask,
    output: Result<serde_json::Value, String>,
) -> Result<ToolOutcome, String> {
    let report = output.and_then(|value| {
        serde_json::from_value::<AgentReport>(value).map_err(|err| err.to_string())
    })?;
    let outcome = merge_child(room, progress, tree, peer, child, &report);
    if report.stop == AgentStop::Failed {
        return Err(report
            .error
            .unwrap_or_else(|| "the child run failed".to_owned()));
    }
    Ok(outcome)
}

/// The mandate checks of one sibling. Returns its mandate and its peer.
fn sibling<'a>(agent: &'a Member, used: u32, name: &str) -> Result<(Mandate, &'a Peer), Refusal> {
    if !agent.mandate.peers.contains(name) {
        return Err(Refusal::NotPermitted);
    }
    let peer = agent
        .peers
        .iter()
        .find(|peer| peer.name == name)
        .ok_or(Refusal::UnknownPeer)?;
    Ok((agent.mandate.delegate(peer, used)?, peer))
}

/// Add the report of one child run to the parent, and answer the model.
fn merge_child(
    room: AnswerRoom<'_>,
    progress: &mut Progress,
    tree: &mut Tree,
    peer: &Peer,
    child: AgentTask,
    report: &AgentReport,
) -> ToolOutcome {
    progress.usage = progress.usage.saturating_add(report.usage);
    progress.add_cost(report.cost_usd_micros);
    progress.merge_rev(report.reversibility.as_deref());
    progress.delegated_steps = progress.delegated_steps.saturating_add(report.steps_used);
    progress.delegated_tool_calls = progress
        .delegated_tool_calls
        .saturating_add(report.tool_calls);
    tree.exercised.extend(report.flow_labels.iter().cloned());
    tree.delegations = tree
        .delegations
        .saturating_add(nested_units(&report.delegations));
    tree.records.extend(report.delegations.iter().cloned());
    tree.records.push(DelegationRecord {
        chain: child
            .mandate
            .map(|mandate| mandate.chain)
            .unwrap_or_default(),
        run_id: report.run_id.clone(),
        stop: Some(report.stop),
        refusal: None,
        usage: report.usage,
        steps_used: report.steps_used,
        tool_calls: report.tool_calls,
        resets: report.resets,
        answer_truncated: false,
        serial: None,
        draws: 0,
        idempotency_key: None,
    });
    let mut outcome = serde_json::json!({
        "agent": peer.name,
        "stop": report.stop,
    });
    room.put(tree, peer, &mut outcome, &report.text);
    let outcome = outcome.to_string();
    ToolOutcome {
        content: outcome,
        is_error: report.stop != AgentStop::Completed,
        workspace: None,
        authorization: None,
        class: None,
        residue: Vec::new(),
        irreversible: Vec::new(),
        kind: None,
        unknown: None,
        undo: None,
        violations: Vec::new(),
    }
}

/// Send one task to a durable peer and wait for its reply (issue #2269).
///
/// The send is recorded with the key `<from>:<seq>`, so replay does not send
/// it again. The reply is a durable promise. The caller races it against the
/// reply deadline, and a durable agent also races it against an interrupt.
///
/// The call takes [`Path::Sent`] once the message is out. The peer can then
/// pivot in its own workflow and never reply, so the Ask counts as P at the
/// send (issue #3007). A refusal before the send takes [`Path::NotRun`].
async fn durable_peer(
    ctx: &WorkflowContext,
    run: Run<'_>,
    agent: &Member,
    progress: &mut Progress,
    tree: &mut Tree,
    peer: &Peer,
    ask: Ask,
) -> Result<(ToolOutcome, Path), String> {
    // Under the phase 2 patch a refusal before the send is `NoEffect`, and
    // a sent message is `Effect` whatever the reply (issue #3027).
    let mode = tree.mode;
    let not_run =
        |outcome: ToolOutcome| Ok((made::mark(mode, outcome, Made::Refused), Path::NotRun));
    let target = peer.agent.as_deref().and_then(|id| AgentId::parse(id).ok());
    let Some(target) = target else {
        return not_run(refuse(agent, tree, Refusal::PeerUnavailable, &peer.name));
    };
    // A durable peer runs its own op with its own effects. A mandate cannot
    // carry an effect set, so a narrowed run never asks one (issue #2439).
    // A probe never asks one for the same reason (issue #2378).
    if run.task.allowed_effects.is_some() || run.task.probe.is_some() {
        return not_run(refuse(agent, tree, Refusal::NotPermitted, &peer.name));
    }
    let target_id = target.as_str();
    if target_id == tree.outbox.self_id || tree.outbox.waiting.iter().any(|id| id == target_id) {
        return not_run(refuse(agent, tree, Refusal::Deadlock, &peer.name));
    }
    let mut mandate = match agent
        .mandate
        .outbound(peer, tree.delegations, &tree.exercised)
    {
        Ok(mandate) => mandate,
        Err(refusal) => return not_run(refuse(agent, tree, refusal, &peer.name)),
    };
    // A read-only segment sends a read-only mandate, as an inline child
    // inherits it (issue #2319).
    mandate.read_only |= run.task.read_only;
    // The caller admits the draws of a strategy under its own tree before
    // it sends anything. The cap of the peer role narrows its cap.
    let draws = match &ask.sample {
        Some(sample) => {
            let strategy = &sample.strategy;
            let admitted = agent.mandate.admit_delegated_draws(
                peer.max_draws,
                strategy.draws(),
                strategy.counts_fan_out(),
                tree.delegations,
            );
            match admitted {
                Ok(units) => units,
                Err(refusal) => return not_run(refuse(agent, tree, refusal, &peer.name)),
            }
        }
        None => 0,
    };
    tree.delegations = tree.delegations.saturating_add(1);
    let seq = tree.outbox.next_seq(target_id);
    let mut promise = ctx.new_promise().map_err(|err| err.to_string())?;
    let mut waiting = tree.outbox.waiting.clone();
    waiting.push(tree.outbox.self_id.clone());
    let envelope = PeerEnvelope {
        from: tree.outbox.from.clone(),
        sender: agent.mandate.holder().to_owned(),
        seq,
        text: ask.text,
        mandate: mandate.clone(),
        flow_labels: tree.exercised.clone(),
        reply_to: Some(promise.id().to_string()),
        waiting,
        mesh: tree.outbox.mesh.clone(),
        sample: ask.sample,
    };
    let key = format!("{}:{seq}", envelope.from);
    let sent = ctx
        .signal_external_workflow_by_id_with_idempotency(
            AGENT_WORKFLOW_NAME,
            target_id,
            ENTITY_OP_SIGNAL,
            EntityMessage::op(AgentOp::PeerMessage(envelope)),
            key.clone(),
        )
        .await;
    match sent {
        // The draw units count once the message is out. A refused send
        // runs no draw, and its record keeps no unit.
        Ok(()) => tree.delegations = tree.delegations.saturating_add(draws),
        Err(HarvestError::ExternalSignalFailed { .. }) => {
            return not_run(refuse(agent, tree, Refusal::PeerUnavailable, &peer.name));
        }
        Err(other) => return Err(other.to_string()),
    }
    let verdict_text = ctx.patched(REPLY_VERDICT_PATCH);
    let timeout = Duration::from_secs(
        peer.reply_timeout_secs
            .unwrap_or(crate::mesh::DEFAULT_REPLY_TIMEOUT_SECS),
    );
    let wait = ReplyWait {
        live: run.live,
        timeout,
        verdict_text,
    };
    let outcome = await_reply(ctx, wait, progress, &mut promise).await?;
    let mut chain = mandate.chain;
    if chain.last().is_none_or(|last| *last != peer.name) {
        chain.push(peer.name.clone());
    }
    let room = AnswerRoom::of(ctx, run.task);
    let sent = PeerSent {
        target_id,
        chain,
        draws,
        key,
        verdict_text,
    };
    let outcome = peer_outcome(room, tree, peer, sent, outcome);
    Ok((made::mark(mode, outcome, Made::Acted), Path::Sent))
}

/// What a `delegate` call asks a durable peer.
struct Ask {
    text: String,
    /// The strategy, if the call asks for one.
    sample: Option<crate::sampling::OpSample>,
}

/// One message that a caller sent to a durable peer.
struct PeerSent<'a> {
    /// The workflow id of the peer.
    target_id: &'a str,
    /// The chain of the record.
    chain: Vec<String>,
    /// The draw units that the caller counted.
    draws: u32,
    /// The idempotency key of the message.
    key: String,
    /// The value of [`REPLY_VERDICT_PATCH`] for this message.
    verdict_text: bool,
}

/// The most characters of a no-reply cause that the model reads. A caller
/// outside the run writes the reason of a rejection, so the cause has a
/// bound.
const MAX_NO_REPLY_CAUSE_CHARS: usize = 256;

/// Why a durable peer sent no reply (issue #2484).
#[derive(Debug, Clone, PartialEq, Eq)]
enum NoReply {
    /// The deadline passed.
    Timeout(Duration),
    /// A caller rejected the reply promise, with this reason.
    Rejected(String),
    /// A person interrupted the wait.
    Interrupted,
}

impl NoReply {
    const fn verdict(&self) -> Refusal {
        match self {
            Self::Timeout(_) => Refusal::ReplyTimeout,
            Self::Rejected(_) => Refusal::ReplyRejected,
            Self::Interrupted => Refusal::ReplyInterrupted,
        }
    }

    fn cause(&self) -> String {
        match self {
            Self::Timeout(timeout) => {
                format!("no reply arrived within {}s", timeout.as_secs())
            }
            Self::Rejected(reason) => reason.clone(),
            Self::Interrupted => {
                "a person interrupted this op while it waited for the reply".to_owned()
            }
        }
    }

    /// The error text that the model reads: the verdict text, then the cause
    /// cut to [`MAX_NO_REPLY_CAUSE_CHARS`].
    fn error(&self, peer: &str) -> String {
        let cause = crate::harness::truncate(&self.cause(), MAX_NO_REPLY_CAUSE_CHARS);
        format!("{}: {cause}", self.verdict().message(peer))
    }

    /// The error text of a history from before [`REPLY_VERDICT_PATCH`]. It
    /// must not change, so it keeps the whole cause.
    fn legacy(&self, peer: &str) -> String {
        format!(
            "the durable agent {peer:?} gave no answer: {}",
            self.cause()
        )
    }
}

/// Record one exchange with a durable peer and answer the model.
fn peer_outcome(
    room: AnswerRoom<'_>,
    tree: &mut Tree,
    peer: &Peer,
    sent: PeerSent<'_>,
    outcome: Result<PeerReply, NoReply>,
) -> ToolOutcome {
    let PeerSent {
        target_id,
        chain,
        draws,
        key,
        verdict_text,
    } = sent;
    match outcome {
        Ok(reply) => {
            // The answer enters this context, so the labels of the peer count.
            tree.exercised.extend(reply.flow_labels.iter().cloned());
            tree.records.push(DelegationRecord {
                chain,
                run_id: Some(target_id.to_owned()),
                stop: reply.stop,
                refusal: reply.refusal,
                usage: TokenUsage::new(u32::try_from(reply.tokens).unwrap_or(u32::MAX), 0),
                steps_used: 0,
                tool_calls: 0,
                resets: 0,
                answer_truncated: false,
                serial: None,
                draws,
                idempotency_key: Some(key),
            });
            if let Some(refusal) = reply.refusal {
                refused(refusal, &peer.name)
            } else {
                // The keys keep their old order, also under the `preserve_order`
                // feature of `serde_json`. The answer key comes first, then
                // `error`, so the cut measures the error too.
                let mut content = serde_json::json!({
                    "agent": peer.name,
                    "stop": reply.stop,
                });
                content["answer"] = "".into();
                content["error"] = serde_json::json!(reply.error);
                room.put(tree, peer, &mut content, &reply.answer);
                let content = content.to_string();
                ToolOutcome {
                    content,
                    is_error: reply.stop != Some(AgentStop::Completed),
                    workspace: None,
                    authorization: None,
                    class: None,
                    residue: Vec::new(),
                    irreversible: Vec::new(),
                    kind: None,
                    unknown: None,
                    undo: None,
                    violations: Vec::new(),
                }
            }
        }
        Err(missing) => {
            // The message went out, so the record keeps the run id. A
            // parent then still counts its unit and its draws. A history
            // from before the gate keeps its old record with no verdict.
            tree.records.push(DelegationRecord {
                chain,
                run_id: Some(target_id.to_owned()),
                stop: None,
                refusal: verdict_text.then(|| missing.verdict()),
                usage: TokenUsage::default(),
                steps_used: 0,
                tool_calls: 0,
                resets: 0,
                answer_truncated: false,
                serial: None,
                draws,
                idempotency_key: Some(key),
            });
            if verdict_text {
                ToolOutcome {
                    content: serde_json::json!({
                        "error": missing.error(&peer.name),
                        "verdict": missing.verdict(),
                    })
                    .to_string(),
                    is_error: true,
                    workspace: None,
                    authorization: None,
                    class: None,
                    residue: Vec::new(),
                    irreversible: Vec::new(),
                    kind: None,
                    unknown: None,
                    undo: None,
                    violations: Vec::new(),
                }
            } else {
                ToolOutcome::error(&missing.legacy(&peer.name))
            }
        }
    }
}

/// How one caller waits for the reply of a durable peer.
#[derive(Debug, Clone, Copy)]
struct ReplyWait {
    /// `true` for a durable agent. It also races the wait against an
    /// interrupt.
    live: bool,
    timeout: Duration,
    /// The value of [`REPLY_VERDICT_PATCH`] for this message.
    verdict_text: bool,
}

/// Wait for the reply of a durable peer until its deadline.
///
/// A durable agent also races the wait against an interrupt. Returns the
/// reply, or why there is none.
async fn await_reply(
    ctx: &WorkflowContext,
    wait: ReplyWait,
    progress: &mut Progress,
    promise: &mut autumn_harvest::durable_promise::DurablePromise<'_>,
) -> Result<Result<PeerReply, NoReply>, String> {
    let ReplyWait {
        live,
        timeout,
        verdict_text,
    } = wait;
    if !live {
        let settled = promise
            .wait_timeout::<serde_json::Value>(timeout)
            .await
            .map_err(|err| err.to_string())?;
        return match settled {
            None => Ok(Err(NoReply::Timeout(timeout))),
            Some(Ok(value)) => decode_reply(value, verdict_text),
            Some(Err(rejected)) => Ok(Err(NoReply::Rejected(rejected.error))),
        };
    }
    let winner = ctx
        .race()
        .signal(&promise.id().signal_name())
        .signal(INTERRUPT_SIGNAL)
        .timer(timeout)
        .run()
        .await
        .map_err(|err| err.to_string())?;
    Ok(match winner.index {
        0 => match PromiseSettlement::decode::<serde_json::Value>(winner.value)
            .map_err(|err| err.to_string())?
        {
            Ok(value) => decode_reply(value, verdict_text)?,
            Err(rejected) => Err(NoReply::Rejected(rejected.error)),
        },
        1 => {
            progress.interrupted = true;
            Err(NoReply::Interrupted)
        }
        _ => Err(NoReply::Timeout(timeout)),
    })
}

/// Decode the value of a resolved reply.
///
/// A caller outside the run can resolve the promise with any value. With
/// the gate, a value that is not a reply is a rejected reply, so the record
/// keeps its verdict and its key (issue #2484). Without the gate, it fails
/// the call with the old error text.
fn decode_reply(
    value: serde_json::Value,
    verdict_text: bool,
) -> Result<Result<PeerReply, NoReply>, String> {
    match serde_json::from_value::<PeerReply>(value) {
        Ok(reply) => Ok(Ok(reply)),
        Err(err) if verdict_text => Ok(Err(NoReply::Rejected(format!(
            "the reply does not decode: {err}"
        )))),
        Err(err) => Err(HarvestError::from(err).to_string()),
    }
}

/// Record a refused delegation to `name` and answer the model.
fn refuse(agent: &Member, tree: &mut Tree, refusal: Refusal, name: &str) -> ToolOutcome {
    let mut chain = agent.mandate.chain.clone();
    chain.push(name.to_owned());
    tree.records.push(DelegationRecord {
        chain,
        run_id: None,
        stop: None,
        refusal: Some(refusal),
        usage: TokenUsage::default(),
        steps_used: 0,
        tool_calls: 0,
        resets: 0,
        answer_truncated: false,
        serial: None,
        draws: 0,
        idempotency_key: None,
    });
    refused(refusal, name)
}

/// The task of a delegated child. It keeps the bounds of the parent task and
/// takes the prompt and the limits of the peer.
///
/// Every field is named, so a new field of [`AgentTask`] must be placed here.
fn child_task(
    task: &AgentTask,
    peer: &Peer,
    input: String,
    mandate: Mandate,
    max_total_tokens: Option<u32>,
) -> AgentTask {
    let opted = task.reversibility.is_some_and(|mode| mode != RevMode::Off);
    AgentTask {
        input,
        system: peer.system.clone(),
        history: Vec::new(),
        session_id: task.session_id.clone(),
        max_steps: peer.max_steps,
        max_total_tokens,
        max_output_tokens: task.max_output_tokens,
        approval_timeout_secs: task.approval_timeout_secs,
        max_request_bytes: task.max_request_bytes,
        deliver: false,
        memory_scope: None,
        followups: None,
        loop_guard: task.loop_guard,
        read_only: task.read_only || mandate.read_only,
        unattended: task.unattended,
        unattended_memory_writes: false,
        run_id_source: task.run_id_source,
        whole_request_budget: task.whole_request_budget,
        tenant: task.tenant.clone(),
        mandate: Some(mandate),
        // The tree holds the labels, so the child task carries none.
        flow_labels: BTreeSet::new(),
        mesh: task.mesh.clone(),
        stream: task.stream,
        // A child never edits the memory of its parent.
        memory_in_state: false,
        transcript_delta: task.transcript_delta,
        parallel_children: task.parallel_children,
        model: peer.model.clone().or_else(|| task.model.clone()),
        // A child has no workspace, so siblings never race on one head
        // (issue #2274).
        workspace: None,
        waiting: Vec::new(),
        // Only a fan-out sets it, after its gate.
        report_failure: false,
        // A child keeps the setting. Its new run holds no notes of the
        // parent (issue #2453).
        context_reset: task.context_reset,
        // A child sweeps nothing. Only the operator gives a run the tool, and
        // the parent pays for its own sweeps (issue #2716).
        sweep: None,
        // The peer has its own prompt, so the guidance and the skills of the
        // parent do not apply to it (issue #2373).
        tool_guidance: std::collections::BTreeMap::new(),
        skills: std::collections::BTreeMap::new(),
        // A child never runs a wider effect than its parent (issue #2439).
        allowed_effects: task.allowed_effects.clone(),
        // A child is part of the draw of its parent, so its requests keep
        // the draw id. It has its own run id, so it drops the root.
        draw: task.draw.as_ref().map(Draw::inherited),
        // Only the answer of the root run is checked (issue #2442).
        answer_check: None,
        // A child of a probe is a probe with the same effects (issue #2378).
        probe: task.probe,
        // A peer is another agent, so it is not of the kind of the parent.
        kind: None,
        // A child runs its whole task. Only the root of a step stops early.
        beam_step: false,
        // A child acts for the end user of its parent (issue #2954).
        principal: task.principal.clone(),
        authorization_timeout_secs: task.authorization_timeout_secs,
        // A child takes the mode of its parent only when it is not `Off`
        // (issue #2997). The parent task holds the effective mode. So a run
        // with no opt-in keeps the old child input bytes. `attended` and
        // the waivers follow the same rule (issue #3001). The waivers are
        // those of the segment source. The model turn of the child keeps
        // those for a tool of the child mandate.
        attended: opted && task.attended,
        reversibility: task.reversibility.filter(|_| opted),
        waivers: if opted {
            task.waivers.clone()
        } else {
            Box::default()
        },
    }
}

/// A delegation that passed every check.
struct Admitted<'a> {
    mandate: Mandate,
    peer: &'a Peer,
    max_total_tokens: Option<u32>,
}

/// Check one delegation to `name`. Returns the child mandate, the peer and
/// the child token cap.
///
/// The checks run in a fixed order: the mandate names the peer, the roster
/// knows it, the mandate allows the hop, and tokens are left.
fn admit<'a>(
    agent: &'a Member,
    task: &AgentTask,
    progress: &Progress,
    tree: &Tree,
    name: &str,
) -> Result<Admitted<'a>, Refusal> {
    if !agent.mandate.peers.contains(name) {
        return Err(Refusal::NotPermitted);
    }
    let peer = agent
        .peers
        .iter()
        .find(|peer| peer.name == name)
        .ok_or(Refusal::UnknownPeer)?;
    let mandate = agent.mandate.delegate(peer, tree.delegations)?;
    let remainder = task
        .max_total_tokens
        .map(|max| max.saturating_sub(progress.usage.total()));
    let max_total_tokens = match (remainder, peer.max_total_tokens) {
        (Some(left), Some(own)) => Some(left.min(own)),
        (left, own) => left.or(own),
    };
    // A cap of zero would still let the child make one model call.
    if max_total_tokens == Some(0) {
        return Err(Refusal::BudgetExhausted);
    }
    Ok(Admitted {
        mandate,
        peer,
        max_total_tokens,
    })
}

/// The tool result of a refused delegation. The model reads the verdict.
fn refused(refusal: Refusal, peer: &str) -> ToolOutcome {
    ToolOutcome {
        content: serde_json::json!({
            "error": refusal.message(peer),
            "verdict": refusal,
        })
        .to_string(),
        is_error: true,
        workspace: None,
        authorization: None,
        class: None,
        residue: Vec::new(),
        irreversible: Vec::new(),
        kind: None,
        unknown: None,
        undo: None,
        violations: Vec::new(),
    }
}

/// The installed harness, or an error that names the fix.
pub(crate) fn harness(ctx: &ActivityContext) -> Result<&AgentHarness, String> {
    ctx.state::<AgentHarness>().ok_or_else(|| {
        ActivityFailure::non_retryable(
            "AgentHarnessMissing",
            "no AgentHarness is installed: pass one to HarvestBuilder::state",
        )
        .into_error_payload()
    })
}

/// One model call, as an activity.
///
/// The budget is wide, because one turn of a large model can run for minutes.
/// A rate limit, a transport fault, an outage or a timeout retries with
/// backoff. Any other failure fails the call at once.
///
/// The turn runs the LLM budget check of its workflow type (issue #1997)
/// before a live model call. A spent budget refuses the turn, and the loop
/// ends under `budget_exceeded`. A response cache hit calls no model, so a
/// spent budget still lets it through (issue #2913).
///
/// A turn that calls the model records one call in the agent cost ledger
/// (issue #1996). `AgentModel::model_id` names the model, and
/// `AgentModel::cost_usd_micros` prices the call. A response cache hit calls
/// no model and spends no tokens, so it records no call.
///
/// A reply over the result cap does not fail the activity. The activity cuts
/// the decision reasons. When the reply still does not fit, it returns a turn
/// with `oversized` set, and the loop ends under `reply_too_large`.
///
/// # Errors
///
/// Returns the provider failure as an activity error payload.
#[activity(
    start_to_close = "15m",
    retry = RetryPolicy::exponential(4, Duration::from_secs(2))
)]
pub async fn agent_model_turn(
    ctx: &ActivityContext,
    request: ModelTurnRequest,
) -> Result<ModelTurn, String> {
    let harness = harness(ctx)?;
    let tenant = cache_tenant(ctx, harness, &request).await;
    let model = request.model.clone();
    // Live text goes to the progress channel of the run. Nothing is stored.
    let publish = |event: &crate::live::LiveEvent| {
        if let Err(err) = ctx.publish_progress(event) {
            tracing::debug!(error = %err, "a live chunk was dropped");
        }
    };
    let (turn, latency) = harness
        .model_turn_timed_in(
            request,
            tenant,
            |_content| {},
            Some(&publish),
            autumn_harvest::time::Timestamp::now(),
            || harness.check_budget(|| ctx.check_llm_budget()),
        )
        .await?;
    if let Some(latency) = latency {
        harness.record_turn(ctx, model.as_deref(), &turn.usage, latency);
    }
    Ok(turn)
}

/// The tenant that scopes the response cache for one turn (issue #1998).
///
/// The activity reads the verified tenant of the run only when the harness
/// has a cache.
async fn cache_tenant(
    ctx: &ActivityContext,
    harness: &AgentHarness,
    request: &ModelTurnRequest,
) -> CacheTenant {
    if !harness.cache_active() {
        return CacheTenant::None;
    }
    let info = ctx.info();
    if shares_run_id(
        &request.run_id,
        &info.workflow_id,
        &info.execution_id.to_string(),
    ) {
        return CacheTenant::Skip;
    }
    // A local activity has no pool, so its read fails. The turn then skips
    // the cache.
    let read = tokio::time::timeout(harness.cache_budget(), ctx.run_tenant())
        .await
        .map_err(|_| "the read timed out".to_owned())
        .and_then(|read| read.map_err(|err| err.to_string()));
    resolve_tenant(read, request.tenant.as_deref())
}

/// Whether the run id of a turn is the workflow id, which a later run can
/// reuse.
///
/// A hit repeats the tool-call ids of the stored answer. Tools take the run
/// id, the step and the call id as an idempotency key. With a shared run
/// id, a hit could give a tool a key that an earlier run used, so the turn
/// skips the cache.
///
/// A delegated child has the run id `{root}:d{n}`, and a draw has
/// `{root}:s{n}` (issue #2440). A draw can delegate, so the suffixes can
/// chain. A later run of the same workflow id gives its children the same
/// ids, so the rule covers each root part of the chain.
fn shares_run_id(run_id: &str, workflow_id: &str, execution_id: &str) -> bool {
    let chain: Vec<&str> = std::iter::successors(Some(run_id), |id| child_root(id)).collect();
    chain.contains(&workflow_id) && !chain.contains(&execution_id)
}

/// The parent run id of a child run id `{root}:d{n}` or `{root}:s{n}`, or
/// `None` for any other run id.
fn child_root(run_id: &str) -> Option<&str> {
    let (root, suffix) = run_id.rsplit_once(':')?;
    let ordinal = suffix
        .strip_prefix('d')
        .or_else(|| suffix.strip_prefix('s'))?;
    (!ordinal.is_empty() && ordinal.bytes().all(|byte| byte.is_ascii_digit())).then_some(root)
}

/// Pick the cache tenant from the verified read and the task field.
///
/// The verified tenant wins over the task field. A caller bound to one
/// tenant writes the task, so the activity does not trust the field alone.
/// With no verified tenant, the task field applies as a declared tenant. A
/// failed read gives an unknown tenant, so the turn skips the cache.
fn resolve_tenant(read: Result<Option<String>, String>, task: Option<&str>) -> CacheTenant {
    match read {
        Ok(Some(verified)) => {
            if task.is_some_and(|task| task != verified) {
                tracing::warn!(
                    "AgentTask::tenant differs from the verified tenant; the cache uses the verified tenant"
                );
            }
            CacheTenant::Verified(verified)
        }
        Ok(None) => CacheTenant::declared(task),
        Err(err) => {
            tracing::warn!(error = %err, "the run tenant read failed; the turn skips the cache");
            CacheTenant::Skip
        }
    }
}

/// One tool call, as an activity.
///
/// It runs once. A tool failure is a result the model reads, not an activity
/// error. A retry would run a side effect twice for no gain.
///
/// The tool gets the cancellation and the deadline of the attempt (issue
/// #2913). The sandbox tool then stops when the run is cancelled, and refuses
/// a run that cannot finish in time.
///
/// The harness also gets the count of the earlier starts of the activity
/// (issue #3020). A crash, a reclaim, a giveback or a redrive can start the
/// call again. Then only a safe repeat runs, and any other call ends as an
/// unknown outcome.
///
/// # Errors
///
/// Returns an error only when no harness is installed.
#[activity(start_to_close = "10m", retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn agent_tool_call(
    ctx: &ActivityContext,
    request: ToolCallRequest,
) -> Result<ToolOutcome, String> {
    tool_call_in(harness(ctx)?, ctx, request).await
}

/// The body of [`agent_tool_call`] on `harness`.
///
/// The SQLite backend runs it with the harness that it captured at
/// registration. An app that replaces the shared state later then keeps
/// its tool calls.
pub(crate) async fn tool_call_in(
    harness: &AgentHarness,
    ctx: &ActivityContext,
    request: ToolCallRequest,
) -> Result<ToolOutcome, String> {
    let cancel = CancellationToken::new();
    let deadline = ctx
        .time_remaining()
        .and_then(|left| tokio::time::Instant::now().checked_add(left));
    let staged = staged_request(harness, ctx, &request);
    let call =
        harness.tool_call_with_starts(request, cancel.clone(), deadline, ctx.earlier_starts());
    let outcome = forward_cancellation(call, &cancel, || activity_cancelled(ctx)).await?;
    if let Some((request, resolved)) = staged {
        crate::reversibility::ledger::stage_call(ctx, &request, &outcome, resolved);
    }
    Ok(outcome)
}

/// The request that the write ledger stages, and whether its tool
/// resolves. `None` with the switch off, so a run with no opt-in clones
/// nothing.
fn staged_request(
    harness: &AgentHarness,
    ctx: &ActivityContext,
    request: &ToolCallRequest,
) -> Option<(ToolCallRequest, bool)> {
    if !ctx.write_ledger_enabled() {
        return None;
    }
    Some((request.clone(), harness.resolves(request)))
}

/// One guarded write, as an activity (issue #3037).
///
/// The workflow sends a call here only under the phase 3 patch. The call
/// must hold a capture, a precondition, an undo intent (M6) or the entry
/// digest of an imported tool (issue #3061). It runs once, as
/// [`agent_tool_call`] does. The tool runs
/// [`Tool::execute_effect`](crate::Tool::execute_effect) with the
/// precondition and the entry digest of the request, and echoes the
/// precondition.
///
/// An old worker has no handler for this activity. It releases the task by
/// capability miss, so it never runs the write unguarded (R12). Past the
/// redelivery budget the task fails, and so does the run.
///
/// # Errors
///
/// Returns an error only when no harness is installed.
#[activity(start_to_close = "10m", retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn agent_tool_effect(
    ctx: &ActivityContext,
    request: ToolCallRequest,
) -> Result<ToolOutcome, String> {
    tool_effect_in(harness(ctx)?, ctx, request).await
}

/// The body of [`agent_tool_effect`] on `harness`, as [`tool_call_in`] is.
pub(crate) async fn tool_effect_in(
    harness: &AgentHarness,
    ctx: &ActivityContext,
    request: ToolCallRequest,
) -> Result<ToolOutcome, String> {
    let cancel = CancellationToken::new();
    let deadline = ctx
        .time_remaining()
        .and_then(|left| tokio::time::Instant::now().checked_add(left));
    let staged = staged_request(harness, ctx, &request);
    let call =
        harness.tool_effect_with_starts(request, cancel.clone(), deadline, ctx.earlier_starts());
    let outcome = forward_cancellation(call, &cancel, || activity_cancelled(ctx)).await?;
    if let Some((request, resolved)) = staged {
        crate::reversibility::ledger::stage_call(ctx, &request, &outcome, resolved);
    }
    Ok(outcome)
}

/// The reconcile of one call whose outcome is unknown, as an activity
/// (issue #3023).
///
/// The workflow runs it inline under `Enforce` and the phase 2 patch. It
/// repeats the harness checks, then asks the tool. A transient failure runs
/// again with an exponential backoff, and `schedule_to_close` ends the
/// retries, also while no worker runs. The workflow reads an activity error
/// or a timeout as unresolved, so the run goes on (R10).
///
/// # Errors
///
/// Returns an error when no harness is installed, and a retryable error
/// for a transient failure of the reconcile.
#[activity(
    start_to_close = "2m",
    schedule_to_close = "10m",
    retry = RetryPolicy::exponential(RECONCILE_ATTEMPTS, Duration::from_secs(1))
)]
pub async fn agent_tool_reconcile(
    ctx: &ActivityContext,
    request: ReconcileRequest,
) -> Result<ToolOutcome, String> {
    tool_reconcile_in(harness(ctx)?, ctx, request).await
}

/// The body of [`agent_tool_reconcile`] on `harness`, as
/// [`tool_call_in`] is.
pub(crate) async fn tool_reconcile_in(
    harness: &AgentHarness,
    ctx: &ActivityContext,
    request: ReconcileRequest,
) -> Result<ToolOutcome, String> {
    let cancel = CancellationToken::new();
    let deadline = ctx
        .time_remaining()
        .and_then(|left| tokio::time::Instant::now().checked_add(left));
    let staged = staged_request(harness, ctx, &request.call);
    let call = harness.tool_reconcile(request, cancel.clone(), deadline);
    let outcome = forward_cancellation(call, &cancel, || activity_cancelled(ctx)).await?;
    if let Some((request, resolved)) = staged {
        crate::reversibility::ledger::stage_call(ctx, &request, &outcome, resolved);
    }
    Ok(outcome)
}

/// The capture of one call before it runs, as an activity (issue #3036).
///
/// The workflow runs it after the approval gate and before the dispatch,
/// only under the phase 3 patch and only for a tool that captures. It
/// repeats the harness checks, then asks the tool. A transient failure runs
/// again with an exponential backoff. The workflow reads a failed capture
/// as a refusal, so the call runs nothing.
///
/// # Errors
///
/// Returns an error when no harness is installed, and a retryable error
/// for a transient failure of the capture.
#[activity(
    start_to_close = "2m",
    retry = RetryPolicy::exponential(CAPTURE_ATTEMPTS, Duration::from_secs(1))
)]
pub async fn agent_tool_capture(
    ctx: &ActivityContext,
    request: CaptureRequest,
) -> Result<Captured, String> {
    tool_capture_in(harness(ctx)?, ctx, request).await
}

/// The body of [`agent_tool_capture`] on `harness`, as [`tool_call_in`]
/// is.
pub(crate) async fn tool_capture_in(
    harness: &AgentHarness,
    ctx: &ActivityContext,
    request: CaptureRequest,
) -> Result<Captured, String> {
    let cancel = CancellationToken::new();
    let deadline = ctx
        .time_remaining()
        .and_then(|left| tokio::time::Instant::now().checked_add(left));
    let call = harness.tool_capture(request, cancel.clone(), deadline);
    forward_cancellation(call, &cancel, || activity_cancelled(ctx)).await
}

/// The compensation of one undo token, as an activity (issue #3038).
///
/// The registry of issue #3041 and the run `agent_compensation` of issue
/// #3048 schedule it. Its input holds refs only. The harness reads the
/// recorded forward call through its undo source and checks the token.
/// The inverse then runs under the recorded principal of the forward
/// call. The activity returns a status with a fixed code, never tool text.
///
/// The harness gets the earlier starts of the activity. A re-dispatch of an
/// inverse that is not idempotent gives `InDoubt` and runs nothing (V20).
/// Only an inverse that the token declares idempotent fails with a
/// retryable error, so only it uses the retry policy. Each other failure
/// gives `InDoubt` with no retry.
///
/// An old worker has no handler for this activity. It releases the task by
/// capability miss, so it never runs an inverse.
///
/// # Errors
///
/// Returns an error when no harness is installed, and a retryable error for
/// a transient failure of an idempotent inverse.
#[activity(
    start_to_close = "10m",
    retry = RetryPolicy::exponential(COMPENSATE_ATTEMPTS, Duration::from_secs(1))
)]
pub async fn agent_tool_compensate(
    ctx: &ActivityContext,
    request: CompensateRequest,
) -> Result<Compensated, String> {
    tool_compensate_in(harness(ctx)?, ctx, request).await
}

/// The body of [`agent_tool_compensate`] on `harness`, as [`tool_call_in`]
/// is.
pub(crate) async fn tool_compensate_in(
    harness: &AgentHarness,
    ctx: &ActivityContext,
    request: CompensateRequest,
) -> Result<Compensated, String> {
    let cancel = CancellationToken::new();
    let deadline = ctx
        .time_remaining()
        .and_then(|left| tokio::time::Instant::now().checked_add(left));
    // The run that waits for a connect answer is the run of this activity,
    // never a run that the input names (issue #3050).
    let caller = Caller {
        execution_id: ctx.execution_id(),
        agent_id: (ctx.workflow_type() == AGENT_WORKFLOW_NAME)
            .then(|| AgentId::parse(ctx.workflow_id()).ok())
            .flatten(),
    };
    let attempt = Attempt {
        cancel: cancel.clone(),
        deadline,
        earlier_starts: ctx.earlier_starts(),
    };
    let staged = ctx.write_ledger_enabled().then(|| request.clone());
    let call = harness.tool_compensate_for(request, Some(caller), attempt);
    let result = forward_cancellation(call, &cancel, || activity_cancelled(ctx)).await?;
    if let Some(request) = staged {
        crate::reversibility::ledger::stage_compensation(ctx, &request, &result);
    }
    Ok(result)
}

/// The most attempts of one capture. A capture is a read, so a retry acts
/// on nothing.
const CAPTURE_ATTEMPTS: u32 = 3;

/// The most attempts of one reconcile. The backoff doubles from a second
/// up to five minutes, so `schedule_to_close` ends the retries first.
const RECONCILE_ATTEMPTS: u32 = 100;

/// How often a tool call asks whether its activity is cancelled (issue
/// #2913). The engine sandbox activity asks at the same rate.
const TOOL_CANCEL_POLL: Duration = Duration::from_millis(25);

/// Run `run` to its end, and fire `cancel` once `cancelled` says yes.
///
/// The run is never dropped. A cancelled tool gets the time to clean up, and
/// its outcome is still the result of the call.
///
/// The check runs next to the run, not between its polls. A slow check, such
/// as a wait for a pool connection, therefore never stalls the tool.
async fn forward_cancellation<T, F>(
    run: impl Future<Output = T>,
    cancel: &CancellationToken,
    mut cancelled: impl FnMut() -> F,
) -> T
where
    F: Future<Output = bool>,
{
    let monitor = async {
        loop {
            tokio::time::sleep(TOOL_CANCEL_POLL).await;
            if cancelled().await {
                cancel.cancel();
                return;
            }
        }
    };
    tokio::pin!(run, monitor);
    let mut watching = true;
    loop {
        tokio::select! {
            output = &mut run => return output,
            () = &mut monitor, if watching => watching = false,
        }
    }
}

/// Whether the activity of `ctx` is cancelled, or its run has ended.
///
/// The check reads the worker token, then the task row at most once a
/// second. A failed read of the row is not a cancellation, so a database
/// fault never stops a tool.
async fn activity_cancelled(ctx: &ActivityContext) -> bool {
    matches!(
        ctx.check_cancellation().await,
        Err(HarvestError::ActivityCancelled(_) | HarvestError::Cancelled(_))
    )
}

/// The memory snapshot of one segment, as an activity.
///
/// # Errors
///
/// Returns an error when no store is installed or the store cannot read.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_memory_snapshot(
    ctx: &ActivityContext,
    scope: MemoryScope,
) -> Result<MemorySnapshot, String> {
    harness(ctx)?.memory_snapshot(scope).await
}

/// One report to the delivery, as an activity.
///
/// # Errors
///
/// Returns the delivery error. The loop records it and goes on.
#[activity(
    start_to_close = "2m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(2))
)]
pub async fn agent_deliver(ctx: &ActivityContext, report: Report) -> Result<(), String> {
    harness(ctx)?.deliver(report).await
}

/// The notice of one parked call, as an activity.
///
/// # Errors
///
/// Returns the delivery error. The loop records it and waits as before.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_approval_notice(ctx: &ActivityContext, call: ParkedCall) -> Result<(), String> {
    harness(ctx)?.notify_approval(call).await
}

/// The notice of one connect wait, as an activity (issue #2954).
///
/// # Errors
///
/// Returns the delivery error. The loop records it and waits as before.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_authorization_notice(
    ctx: &ActivityContext,
    wait: ParkedAuthorization,
) -> Result<(), String> {
    harness(ctx)?.notify_authorization(wait).await
}

/// The heartbeat precheck, as an activity.
///
/// # Errors
///
/// Returns an error only when no harness is installed.
#[activity(start_to_close = "1m", retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn agent_precheck(ctx: &ActivityContext, task: HeartbeatTask) -> Result<bool, String> {
    harness(ctx)?.precheck_tick(task).await
}

/// The peers of the roster that a mandate names, as an activity.
///
/// A run reads its peers once, at its start. Replay reads the record, so a
/// roster change cannot change a recorded run.
///
/// # Errors
///
/// Returns an error only when no harness is installed.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_discover_peers(
    ctx: &ActivityContext,
    names: Vec<String>,
) -> Result<Vec<Peer>, String> {
    Ok(harness(ctx)?.discover_peers(&names))
}

/// The workflows to register on a `HarvestBuilder`.
///
/// They are `agent_loop`, `agent_heartbeat`, the durable `agent`, the
/// strategy runs `agent_draws`, `agent_sample` and `agent_sweep`, and the
/// pass `agent_consolidate`. The post-terminal undo `agent_compensation`
/// joins them (issue #3048).
///
/// With the `eval` feature, it also holds the refine run `agent_refine`
/// (issue #2380).
#[must_use]
pub fn workflows() -> Vec<WorkflowInfo> {
    #[allow(unused_mut)]
    let mut list = vec![
        agent_loop_info(),
        agent_heartbeat_info(),
        agent_info(),
        crate::sampling::agent_draws_info(),
        crate::sampling::agent_sample_info(),
        crate::sampling::agent_sweep_info(),
        crate::consolidate::agent_consolidate_info(),
        crate::consolidate_all::agent_consolidate_all_info(),
        crate::compensation::agent_compensation_info(),
    ];
    #[cfg(feature = "eval")]
    list.push(crate::refine::agent_refine_info());
    list
}

/// The activities to register on a `HarvestBuilder`.
#[must_use]
pub fn activities() -> Vec<ActivityInfo> {
    #[allow(unused_mut)]
    let mut list = vec![
        agent_model_turn_info(),
        agent_tool_call_info(),
        agent_tool_reconcile_info(),
        agent_tool_capture_info(),
        agent_tool_effect_info(),
        agent_tool_compensate_info(),
        crate::compensation::agent_compensation_admit_info(),
        crate::compensation::agent_compensation_close_info(),
        agent_memory_snapshot_info(),
        agent_deliver_info(),
        agent_approval_notice_info(),
        agent_authorization_notice_info(),
        agent_precheck_info(),
        agent_discover_peers_info(),
        agent_profile_info(),
        agent_profile_overlay_info(),
        agent_memory_reset_info(),
        agent_memory_count_info(),
        agent_transcript_count_info(),
        agent_transcript_erase_info(),
        agent_workspace_retain_info(),
        agent_workspace_reset_info(),
        agent_workspace_floor_info(),
        crate::refine::agent_refine_propose_info(),
        crate::sampling::agent_sampling_policy_info(),
        crate::refine::agent_refine_policy_info(),
        crate::score::agent_score_info(),
        crate::answer_check::agent_answer_check_info(),
        crate::score::agent_sample_score_info(),
        crate::sampling::agent_sweep_items_info(),
        crate::sampling::agent_vote_key_info(),
        crate::consolidate::agent_consolidate_read_info(),
        crate::consolidate::agent_consolidate_turn_info(),
        crate::consolidate::agent_consolidate_write_info(),
        crate::consolidate_all::agent_consolidate_due_info(),
        crate::consolidate::agent_episode_append_info(),
        crate::consolidate::agent_episode_reset_info(),
        crate::refine::agent_refine_lesson_info(),
        crate::refine::agent_lesson_match_info(),
        crate::refine::agent_lesson_erase_info(),
    ];
    #[cfg(feature = "eval")]
    list.extend([
        crate::refine::agent_refine_start_info(),
        crate::refine::agent_refine_probe_info(),
        crate::refine::agent_refine_compose_info(),
        crate::refine::agent_refine_select_info(),
        crate::refine::agent_refine_adopt_info(),
        crate::refine::agent_refine_decide_info(),
        crate::refine::agent_refine_trial_info(),
    ]);
    list
}

/// Register the agent workflows, their activities and `harness` on a
/// worker builder.
///
/// It needs no backend feature. Each activity reads the harness with
/// `ActivityContext::state`. The Postgres worker and the SQLite driver of
/// `HarvestPlugin` both give the builder state to an `#[activity]` body.
/// A worker with no harness fails each call as `AgentHarnessMissing`. Call
/// it once per builder.
#[must_use]
pub fn register(
    builder: autumn_harvest::builder::HarvestBuilder,
    harness: AgentHarness,
) -> autumn_harvest::builder::HarvestBuilder {
    builder
        .workflows(workflows())
        .activities(activities())
        .state(harness)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reversibility::{RECEIVER_READ_ONLY, UNCLASSIFIED};
    use proptest::prelude::*;
    use serde_json::json;

    /// The parents of [`child_task_input_bytes_unchanged_without_opt_in`].
    /// None opts in, though the second sets every reversibility field but
    /// the mode.
    fn parents_without_opt_in() -> [AgentTask; 2] {
        let parent = AgentTask::new("plan the trip")
            .session(crate::SessionId::new("support/acct-1"))
            .tenant("acme")
            .model("big")
            .stream()
            .parallel_children(4)
            .unattended()
            .principal(crate::Principal::end_user("u-1"))
            .authorization_timeout(Duration::from_secs(90));
        let waived = AgentTask {
            attended: true,
            reversibility: Some(crate::RevMode::Off),
            waivers: Box::new([crate::Waiver::Native {
                tool: "search".to_owned(),
                scope: crate::ToolEffect::ReadOnly,
                class: crate::Reversibility::Clean,
                sources: BTreeSet::from([crate::WaiverSource::Run]),
                expires_at: None,
            }]),
            ..parent.clone()
        };
        [parent, waived]
    }

    /// Hub section 5, criterion 1, the task share (issue #2989). A run with
    /// no opt-in starts each child with the bytes of a pinned input. The
    /// fixture holds the bytes that `trunk-dev` at `ac29833` gives for the
    /// first parent, before any reversibility field existed.
    #[test]
    fn child_task_input_bytes_unchanged_without_opt_in() {
        const PINNED: &str = include_str!("../tests/fixtures/child_task_input_2989.json");
        let peer = Peer::new("researcher", "Finds facts.").model("small");
        for parent in parents_without_opt_in() {
            let mandate = Mandate::new("planner").peers(["researcher"]);
            let child = child_task(&parent, &peer, "find it".into(), mandate, Some(500));
            let bytes = serde_json::to_string(&child).expect("the child task encodes");
            assert_eq!(bytes, PINNED.trim_end());
        }
    }

    /// A native waiver of `tool` for the sources `sources`.
    fn waiver_of(tool: &str, sources: &[crate::WaiverSource]) -> crate::Waiver {
        crate::Waiver::Native {
            tool: tool.to_owned(),
            scope: crate::ToolEffect::External,
            class: crate::Reversibility::Irreversible,
            sources: sources.iter().copied().collect(),
            expires_at: None,
        }
    }

    /// A child takes the mode, `attended` and the waivers of its parent
    /// only when the mode is not `Off` (issues #2997 and #3001). It copies
    /// the waivers unfiltered.
    #[test]
    fn a_child_takes_the_gate_fields_only_when_the_mode_is_on() {
        let peer = Peer::new("researcher", "Finds facts.");
        let waivers: Box<[crate::Waiver]> = Box::new([
            waiver_of("email", &[crate::WaiverSource::Run]),
            waiver_of("post", &[crate::WaiverSource::Heartbeat]),
        ]);
        for mode in [RevMode::Shadow, RevMode::Enforce] {
            let parent = AgentTask {
                reversibility: Some(mode),
                attended: true,
                waivers: waivers.clone(),
                ..AgentTask::new("go")
            };
            let mandate = Mandate::new("planner").peers(["researcher"]);
            let child = child_task(&parent, &peer, "find it".into(), mandate, None);
            assert_eq!(child.reversibility, Some(mode));
            assert!(child.attended);
            assert_eq!(child.waivers, waivers);
        }
        for off in [None, Some(RevMode::Off)] {
            let parent = AgentTask {
                reversibility: off,
                attended: true,
                waivers: waivers.clone(),
                ..AgentTask::new("go")
            };
            let mandate = Mandate::new("planner").peers(["researcher"]);
            let child = child_task(&parent, &peer, "find it".into(), mandate, None);
            assert_eq!(child.reversibility, None);
            assert!(!child.attended && child.waivers.is_empty());
        }
    }

    /// Section 5.2 of the phase 1 record (issue #3001). A segment that is
    /// not `Off` keeps the waivers of its source. A follow-up segment is
    /// not attended. An `Off` segment keeps the defaults.
    #[test]
    fn a_segment_takes_the_waivers_of_its_source() {
        let email = waiver_of("email", &[crate::WaiverSource::Run]);
        let post = waiver_of("post", &[crate::WaiverSource::Followup]);
        let task = AgentTask {
            attended: true,
            waivers: Box::new([email.clone(), post.clone()]),
            ..AgentTask::new("go")
        };
        let shadow = RevRun {
            mode: RevMode::Shadow,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        let (attended, waivers) = segment_gate(&task, shadow, false, ReportSource::Run);
        assert!(attended);
        assert_eq!(&*waivers, [email]);
        let (attended, waivers) = segment_gate(&task, shadow, true, ReportSource::Followup);
        assert!(!attended, "no person is present when a follow-up wakes");
        assert_eq!(&*waivers, [post]);
        let (attended, waivers) = segment_gate(&task, RevRun::OFF, false, ReportSource::Run);
        assert!(!attended && waivers.is_empty());
    }

    /// The model turn sends only the waivers for a tool of the mandate of
    /// the run, and none when the mode is `Off` (issue #3001).
    #[test]
    fn a_turn_sends_the_waivers_of_its_mandate() {
        let email = waiver_of("email", &[crate::WaiverSource::Run]);
        let post = waiver_of("post", &[crate::WaiverSource::Run]);
        let task = AgentTask {
            attended: true,
            waivers: Box::new([email.clone(), post]),
            ..AgentTask::new("go")
        };
        let shadow = RevRun {
            mode: RevMode::Shadow,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        let member = Member::bare(Mandate::new("clerk").tools(["email"]));
        let run = Run {
            task: &task,
            agent: Some(&member),
            live: false,
        };
        let rev = rev_turn(run, shadow).expect("a Shadow turn sends rev");
        assert!(rev.attended);
        assert_eq!(&*rev.waivers, [email]);
        assert_eq!(rev_turn(run, RevRun::OFF), None);
    }

    #[test]
    fn a_delegated_child_acts_for_the_end_user_of_its_parent() {
        let parent = AgentTask::new("go")
            .principal(crate::Principal::end_user("u-1"))
            .authorization_timeout(Duration::from_secs(90));
        let peer = Peer::new("researcher", "Finds facts.");
        let mandate = Mandate::new("planner").peers(["researcher"]);
        let child = child_task(&parent, &peer, "find it".into(), mandate, None);
        assert_eq!(child.principal, parent.principal);
        assert_eq!(child.authorization_timeout_secs, 90);
    }

    #[test]
    fn a_task_from_before_the_principal_decodes_with_the_defaults() {
        let old = json!({"input": "go", "max_steps": 8, "approval_timeout_secs": 60});
        let task: AgentTask = serde_json::from_value(old).unwrap();
        assert_eq!(task.principal, None);
        assert_eq!(
            task.authorization_timeout_secs,
            crate::authorization::DEFAULT_AUTHORIZATION_TIMEOUT_SECS
        );
        let wire = serde_json::to_value(AgentTask::new("go")).unwrap();
        assert!(wire.get("principal").is_none(), "{wire}");
        // A child of a history from before the field keeps its recorded
        // input, so the default timeout is not serialized.
        assert!(wire.get("authorization_timeout_secs").is_none(), "{wire}");
        let peer = Peer::new("researcher", "Finds facts.");
        let mandate = Mandate::new("planner").peers(["researcher"]);
        let child = child_task(&task, &peer, "find it".into(), mandate, None);
        let child = serde_json::to_value(child).unwrap();
        assert!(child.get("authorization_timeout_secs").is_none(), "{child}");
        assert!(child.get("principal").is_none(), "{child}");
        let set = AgentTask::new("go").authorization_timeout(Duration::from_secs(5));
        let set = serde_json::to_value(set).unwrap();
        assert_eq!(set["authorization_timeout_secs"], 5);
    }

    #[tokio::test]
    async fn a_cancelled_activity_fires_the_token_of_its_tool() {
        let cancel = CancellationToken::new();
        let asked = std::sync::atomic::AtomicUsize::new(0);
        let tool = {
            let cancel = cancel.clone();
            async move {
                cancel.cancelled().await;
                "stopped"
            }
        };
        let out = forward_cancellation(tool, &cancel, || {
            let n = asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::future::ready(n >= 2)
        })
        .await;
        assert_eq!(out, "stopped", "the tool ends on its own after the token");
        assert_eq!(
            asked.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "no question after the token fired"
        );
    }

    #[tokio::test]
    async fn a_live_activity_leaves_its_tool_alone() {
        let cancel = CancellationToken::new();
        let tool = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            7
        };
        let out = forward_cancellation(tool, &cancel, || std::future::ready(false)).await;
        assert_eq!(out, 7);
        assert!(!cancel.is_cancelled());
    }

    #[tokio::test]
    async fn a_slow_cancellation_check_never_stalls_the_tool() {
        let cancel = CancellationToken::new();
        let tool = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            7
        };
        let out = tokio::time::timeout(
            Duration::from_secs(5),
            forward_cancellation(tool, &cancel, std::future::pending::<bool>),
        )
        .await
        .expect("the tool ends while the check hangs");
        assert_eq!(out, 7);
    }

    #[tokio::test]
    async fn a_test_context_is_not_cancelled() {
        assert!(!activity_cancelled(&ActivityContext::new_test()).await);
    }

    /// The batching of one round before issue #2483, at the `ToolCall`
    /// level. Returns `(start, len)` pairs.
    fn old_batches(
        calls: &[ToolCall],
        decisions: &[ToolDecision],
        agent: Option<&Member>,
        bound: u32,
    ) -> Vec<(usize, usize)> {
        let bound = usize::try_from(bound.min(MAX_PARALLEL_CHILDREN)).unwrap_or(1);
        let Some(agent) = agent else {
            return Vec::new();
        };
        let batchable = |position: usize| {
            let call = &calls[position];
            call.name == DELEGATE_TOOL
                && matches!(decisions.get(position), Some(ToolDecision::Allow))
                && delegate_args(&call.arguments)
                    .and_then(|args| agent.peers.iter().find(|peer| peer.name == args.agent))
                    .is_some_and(|peer| peer.agent.is_none())
        };
        let mut batches = Vec::new();
        let mut start = 0;
        while start < calls.len() {
            if !batchable(start) {
                start += 1;
                continue;
            }
            let mut end = start + 1;
            while end < calls.len() && end - start < bound && batchable(end) {
                end += 1;
            }
            if end - start >= 2 {
                batches.push((start, end - start));
            }
            start = end;
        }
        batches
    }

    /// A call of a round: a delegation to an inline, a durable or an
    /// unknown peer, a delegation with bad arguments, or another tool.
    fn call() -> impl Strategy<Value = ToolCall> {
        let delegate = |agent: &str| ToolCall {
            id: "c".into(),
            name: DELEGATE_TOOL.into(),
            arguments: json!({"agent": agent, "task": "t"}),
        };
        prop_oneof![
            Just(delegate("inline")),
            Just(delegate("durable")),
            Just(delegate("unknown")),
            Just(ToolCall {
                id: "c".into(),
                name: DELEGATE_TOOL.into(),
                arguments: json!({"agent": "inline"}),
            }),
            Just(ToolCall {
                id: "c".into(),
                name: "note".into(),
                arguments: json!({}),
            }),
        ]
    }

    fn decision() -> impl Strategy<Value = ToolDecision> {
        prop_oneof![
            Just(ToolDecision::Allow),
            Just(ToolDecision::RequireApproval { reason: "r".into() }),
            Just(ToolDecision::Deny { reason: "d".into() }),
        ]
    }

    proptest! {
        /// The plan batches each round exactly as the code before issue
        /// #2483 did, so a recorded run replays the same. A round may hold
        /// fewer decisions than calls.
        #[test]
        fn a_round_plan_batches_as_before(
            calls in prop::collection::vec(call(), 0..12),
            decisions in prop::collection::vec(decision(), 0..12),
            bound in 0u32..20,
            mandated in any::<bool>(),
        ) {
            let id = crate::agent::AgentId::new("peer", "p1").unwrap();
            let agent = Member {
                mandate: Mandate::new("root"),
                peers: vec![
                    Peer::new("inline", "Inline."),
                    Peer::agent("durable", "Durable.", &id),
                ],
                sample_schema: false,
            };
            let agent = mandated.then_some(&agent);
            let plan = round_plan(&calls, &decisions, agent, bound);
            let leads: Vec<(usize, usize)> = plan
                .iter()
                .enumerate()
                .filter_map(|(at, step)| match step {
                    Step::Lead(len) => Some((at, *len)),
                    _ => None,
                })
                .collect();
            prop_assert_eq!(plan.len(), calls.len());
            prop_assert_eq!(leads, old_batches(&calls, &decisions, agent, bound));
        }

        /// Issue #3006. Under `Enforce` the plan batches nothing and names
        /// no `SerialReason`, so each delegation runs inline. Under `Off`
        /// and `Shadow` the plan is the plan of the task bound.
        #[test]
        fn under_enforce_the_round_plan_runs_each_delegation_inline(
            calls in prop::collection::vec(call(), 0..12),
            decisions in prop::collection::vec(decision(), 0..12),
            bound in 0u32..20,
        ) {
            let agent = Member {
                mandate: Mandate::new("root"),
                peers: vec![Peer::new("inline", "Inline.")],
                sample_schema: false,
            };
            let enforced = kernel::fan_out_bound(RevMode::Enforce, bound);
            let plan = round_plan(&calls, &decisions, Some(&agent), enforced);
            prop_assert!(plan.iter().all(|step| *step == Step::Skip));
            for mode in [RevMode::Off, RevMode::Shadow] {
                let parallel = kernel::fan_out_bound(mode, bound);
                prop_assert_eq!(
                    round_plan(&calls, &decisions, Some(&agent), parallel),
                    round_plan(&calls, &decisions, Some(&agent), bound)
                );
            }
        }
    }

    // Issue #2481: a peer lookup recorded before the limit has no
    // `answer_limit`. Its run replays with the old cut and the old shape.
    #[test]
    fn a_legacy_lookup_keeps_the_old_cut_and_shape() {
        let peer: Peer = serde_json::from_value(serde_json::json!({
            "name": "researcher",
            "description": "R.",
            "max_steps": 8,
        }))
        .unwrap();
        assert_eq!(peer.answer_limit, None);
        assert_eq!(LEGACY_ANSWER_LIMIT, 8_000, "old histories pin this value");
        let mut result = serde_json::json!({"agent": "researcher", "stop": "completed"});
        let cut = put_answer(&mut result, &peer, &"x".repeat(8_050), 10);
        assert!(!cut, "a legacy run sets no record flag");
        let want = serde_json::json!({
            "agent": "researcher",
            "stop": "completed",
            "answer": format!("{}…[truncated]", "x".repeat(8_000)),
        });
        assert_eq!(result, want);
    }

    // Issue #2481: a resolved lookup cuts at its limit and marks the cut.
    #[test]
    fn a_resolved_lookup_marks_the_cut() {
        let peer = Peer::new("researcher", "R.").answer_limit(3);
        let mut result = serde_json::json!({"agent": "researcher"});
        assert!(put_answer(&mut result, &peer, "abcd", usize::MAX));
        assert_eq!(result["answer"], "abc…[truncated]");
        assert_eq!(result["truncated"], true);
        let mut result = serde_json::json!({"agent": "researcher"});
        assert!(!put_answer(&mut result, &peer, "abc", usize::MAX));
        assert_eq!(result["answer"], "abc");
        assert_eq!(result["truncated"], false);
    }

    // Issue #2481: the byte share also cuts, on a char boundary.
    #[test]
    fn a_resolved_lookup_cuts_to_the_byte_share() {
        let peer = Peer::new("researcher", "R.").answer_limit(usize::MAX);
        let mut result = serde_json::json!({"agent": "a"});
        // The frame `{"agent":"a","answer":"","truncated":false}` is 43
        // bytes. One "é" (2 bytes) and the mark (14 bytes) fill 59 bytes.
        assert!(put_answer(&mut result, &peer, &"é".repeat(20), 59));
        assert_eq!(result["answer"], "é…[truncated]");
        assert_eq!(result["truncated"], true);
        assert!(result.to_string().len() <= 59);
        let mut result = serde_json::json!({"agent": "a"});
        assert!(!put_answer(&mut result, &peer, "éééé", 100));
        assert_eq!(result["answer"], "éééé");
        assert_eq!(result["truncated"], false);
    }

    // Issue #2481: the cut measures the encoded result, so an escaped
    // character counts with its escape.
    #[test]
    fn an_escaped_answer_cuts_to_the_encoded_size() {
        let peer = Peer::new("researcher", "R.").answer_limit(usize::MAX);
        let mut result = serde_json::json!({"agent": "a"});
        assert!(put_answer(&mut result, &peer, &"\0".repeat(100), 100));
        assert!(result.to_string().len() <= 100, "{result}");
        assert!(result["answer"].as_str().unwrap().ends_with("…[truncated]"));
    }

    // The escape length matches `serde_json` for each ASCII character and a
    // few wider ones.
    #[test]
    fn the_escape_length_matches_serde_json() {
        let wide = ['é', '漢', '🎉', '\u{7f}', '\u{2028}'];
        for c in (0_u8..=0x7f).map(char::from).chain(wide) {
            let encoded = serde_json::to_string(&c.to_string()).unwrap();
            assert_eq!(escaped_char_len(c), encoded.len() - 2, "{c:?}");
        }
    }

    // A fixed list of answers with each kind of escape, for the bound below.
    fn escape_cases() -> Vec<String> {
        let all: String = (0_u8..=0x7f).map(char::from).collect();
        vec![
            all.repeat(3),
            "\"\\\n\t\0é漢🎉".repeat(20),
            "plain text ".repeat(40),
            String::new(),
        ]
    }

    // Issue #2481: each encoded result fits a share that can hold the frame
    // and the mark. A kept answer is a prefix of the original.
    #[test]
    fn each_encoded_result_fits_its_share() {
        let peer = Peer::new("researcher", "R.").answer_limit(usize::MAX);
        // The frame `{"agent":"a","answer":"","stop":"completed","truncated":false}`
        // is 62 bytes. The mark adds 14.
        for answer in escape_cases() {
            for max_bytes in [76, 77, 81, 100, 257, 1_000] {
                let mut result = serde_json::json!({"agent": "a", "stop": "completed"});
                let cut = put_answer(&mut result, &peer, &answer, max_bytes);
                assert!(
                    result.to_string().len() <= max_bytes,
                    "{max_bytes}: {result}"
                );
                let shown = result["answer"].as_str().unwrap();
                let kept = shown.strip_suffix("…[truncated]").unwrap_or(shown);
                assert!(answer.starts_with(kept), "{max_bytes}");
                assert_eq!(cut, kept.len() < answer.len(), "{max_bytes}");
            }
        }
    }

    // A share too small for the frame and the mark keeps the mark only. The
    // parent model still sees the cut.
    #[test]
    fn a_tiny_share_keeps_the_mark_only() {
        let peer = Peer::new("researcher", "R.").answer_limit(usize::MAX);
        let mut result = serde_json::json!({"agent": "a"});
        assert!(put_answer(&mut result, &peer, "abc", 10));
        assert_eq!(result["answer"], "…[truncated]");
        assert_eq!(result["truncated"], true);
    }

    #[test]
    fn the_flow_state_after_a_turn_skips_denied_calls() {
        let labels = |names: &[&str]| -> BTreeSet<String> {
            names.iter().map(|name| (*name).to_owned()).collect()
        };
        // A released rule is a set of labels.
        let rule = |names: &[&str]| -> Released { std::iter::once(labels(names)).collect() };
        let tree = Tree {
            root: "r".into(),
            rounds: 0,
            delegations: 0,
            exercised: labels(&["old"]),
            released: Released::new(),
            records: Vec::new(),
            outbox: Outbox::default(),
            mode: RevRun::OFF,
            rev: RevCounters::default(),
            unit: UnitState::first(RevRun::OFF, &mut RevCounters::default()),
            demoted: BTreeMap::new(),
            violations: 0,
            unresolved: Unresolveds::new(),
            shadow_pending: Unresolveds::new(),
            registry: Registry::default(),
            accepted: None,
        };
        let ask = ToolDecision::RequireApproval {
            reason: "ask".into(),
        };
        let deny = ToolDecision::Deny {
            reason: "no".into(),
        };
        let turn = ModelTurn {
            cost_usd_micros: None,
            content: Vec::new(),
            stop: StopReason::ToolUse,
            usage: TokenUsage::default(),
            decisions: vec![ToolDecision::Allow, deny, ask],
            cache_hit: false,
            labels: vec![labels(&["a"]), labels(&["denied"]), labels(&["c"])],
            releases: vec![rule(&["x"]), rule(&["denied"]), rule(&["y"])],
            oversized: false,
            interruptible: Vec::new(),
            classes: Vec::new(),
            waived: Vec::new(),
            captures: Vec::new(),
            compensates: Vec::new(),
            entry_digests: std::collections::BTreeMap::new(),
        };
        let (exercised, released) = flow_after(&tree, &turn);
        assert_eq!(
            exercised,
            labels(&["old", "a", "c"]),
            "a denied call adds none"
        );
        assert_eq!(released, rule(&["y"]), "only a call that asks can release");
    }

    #[test]
    fn the_placeholder_is_as_long_as_every_fixed_answer() {
        // The round reserves one placeholder per call. Any fixed answer that
        // replaces it must not grow the next request.
        let reserved = json_len(&placeholder());
        for message in [
            DROPPED_FULL,
            NOT_RUN_FULL,
            NOT_RUN_LOOP,
            NOT_RUN_STALE,
            NOT_RUN_INTERRUPTED,
            NOT_RUN_RESET,
            INTERRUPTED_CALL,
            INTERRUPTED_APPROVAL,
        ] {
            let answer = ToolOutcome::error(message).content;
            assert!(json_len(&answer) <= reserved, "{message}");
        }
        // The round budget of a recorded run holds this length. A longer
        // fixed answer would change how that run replays.
        assert_eq!(
            reserved,
            json_len(&ToolOutcome::error(NOT_RUN_STALE).content)
        );
    }

    /// The mode of an opted-in run under a `Shadow` ceiling.
    const SHADOW: RevRun = RevRun {
        mode: RevMode::Shadow,
        vocab: 1,
        unknown_outcome: false,
        compensation: false,
    };

    /// The mode of an opted-in run under an `Enforce` ceiling.
    const ENFORCE: RevRun = RevRun {
        mode: RevMode::Enforce,
        ..SHADOW
    };

    /// Counters that hold only `units`.
    fn units(units: u64) -> RevCounters {
        RevCounters {
            units,
            ..RevCounters::default()
        }
    }

    /// Issue #3002. A call steps the unit of its tree. The pivot rule reads
    /// the bound, and the phase moves on the landing of the path. A call
    /// that ended on an authorization ask changes nothing. An interrupted
    /// call lands `Unknown`, so a P bound stays P. A slot with no bound is
    /// a run with the mode `Off`, and nothing moves.
    #[test]
    fn a_call_steps_the_unit_of_its_tree() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, CallClass, Phase, Reversibility};
        use crate::tool::ToolEffect;
        let email = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let bound = Bound {
            class: Some(email.clone()),
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        let mut tree = bare_tree();
        tree.mode = SHADOW;
        tree.unit = UnitState::first(SHADOW, &mut tree.rev);
        let mut outcome = ToolOutcome::ok("sent");
        outcome.class = Some(email);

        let step = UnitStep::start(&mut tree, slot, "email", false, false);
        UnitStep::finish(step, &mut tree, Path::Asked.reached(&outcome));
        assert_eq!((tree.unit.seq, tree.unit.phase), (1, Phase::Open));

        let step = UnitStep::start(&mut tree, slot, "email", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!((tree.unit.seq, tree.unit.phase), (1, Phase::Committed));
        assert_eq!(tree.rev.pivot_asks, 0);

        let step = UnitStep::start(&mut tree, slot, "email", false, false);
        UnitStep::finish(step, &mut tree, Path::Interrupted.reached(&outcome));
        assert_eq!((tree.unit.seq, tree.unit.phase), (2, Phase::Committed));
        assert_eq!((tree.rev.pivot_asks, tree.rev.units), (1, 2));

        // A person approved the call, so its recorded Ask was app load.
        let step = UnitStep::start(&mut tree, slot, "email", true, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!((tree.rev.pivot_asks, tree.rev.units), (1, 3));

        let before = tree.unit;
        let step = UnitStep::start(&mut tree, Slot::round(0, 0), "email", false, false);
        assert!(step.is_none());
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!(tree.unit, before);
    }

    /// Record section 5.3 (#2995). A ran outcome with no class counts in
    /// `unclassified_outcomes`: an old worker that dropped `rev`, a mandate
    /// refusal or an unknown tool. It lands `Unknown`, so a P bound commits
    /// the unit. A ran outcome with a class, a call that did not run and a
    /// run with the mode `Off` count nothing.
    #[test]
    fn a_ran_outcome_with_no_class_counts_as_unclassified() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, CallClass, Phase, Reversibility};
        use crate::tool::ToolEffect;
        let email = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let bound = Bound {
            class: Some(email.clone()),
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        let mut tree = bare_tree();
        tree.mode = SHADOW;
        tree.unit = UnitState::first(SHADOW, &mut tree.rev);
        let dropped = ToolOutcome::ok("sent");
        let mut classed = ToolOutcome::ok("sent");
        classed.class = Some(email);

        let step = UnitStep::start(&mut tree, slot, "email", false, false);
        UnitStep::finish(step, &mut tree, Path::Asked.reached(&dropped));
        assert_eq!(tree.rev.unclassified_outcomes, 0);

        let step = UnitStep::start(&mut tree, slot, "email", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&dropped));
        assert_eq!(tree.rev.unclassified_outcomes, 1);
        assert_eq!((tree.unit.seq, tree.unit.phase), (1, Phase::Committed));

        let step = UnitStep::start(&mut tree, slot, "email", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&classed));
        assert_eq!(tree.rev.unclassified_outcomes, 1);

        let step = UnitStep::start(&mut tree, Slot::round(0, 0), "email", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&dropped));
        assert_eq!(tree.rev.unclassified_outcomes, 1);
    }

    /// Issue #3022. A run that passed the phase 2 patch folds the recorded
    /// kind. A `NoEffect` error keeps the unit `Open`, where a run without
    /// the patch reads it as `Unknown` and commits. An `Unknown` kind
    /// commits in both.
    #[test]
    fn a_patched_run_folds_the_recorded_kind() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, CallClass, OutcomeKind, Phase, Reversibility};
        use crate::tool::ToolEffect;
        let email = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let bound = Bound {
            class: Some(email.clone()),
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        let mut refused = ToolOutcome::error("refused");
        refused.class = Some(email.clone());
        refused.kind = Some(OutcomeKind::NoEffect);
        let mut unknown = ToolOutcome::error("timed out");
        unknown.class = Some(email);
        unknown.kind = Some(OutcomeKind::Unknown);
        for (patched, outcome, phase) in [
            (true, &refused, Phase::Open),
            (false, &refused, Phase::Committed),
            (true, &unknown, Phase::Committed),
            (false, &unknown, Phase::Committed),
        ] {
            let mode = RevRun {
                unknown_outcome: patched,
                compensation: false,
                ..SHADOW
            };
            let mut tree = bare_tree();
            tree.mode = mode;
            tree.unit = UnitState::first(mode, &mut tree.rev);
            let step = UnitStep::start(&mut tree, slot, "email", false, false);
            UnitStep::finish(step, &mut tree, Path::Ran.reached(outcome));
            assert_eq!(tree.unit.phase, phase, "{patched} {:?}", outcome.kind);
        }
    }

    /// Hub M7. A run that passed the phase 2 patch fails the workflow task
    /// on a recorded catch-all kind.
    #[test]
    #[should_panic(expected = "does not know")]
    fn a_patched_run_fails_the_task_on_a_catch_all_kind() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Bound, OutcomeKind};
        let bound = Bound {
            class: None,
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        let mode = RevRun {
            unknown_outcome: true,
            compensation: false,
            ..SHADOW
        };
        let mut tree = bare_tree();
        tree.mode = mode;
        tree.unit = UnitState::first(mode, &mut tree.rev);
        let mut outcome = ToolOutcome::ok("sent");
        outcome.kind = Some(OutcomeKind::Other);
        let step = UnitStep::start(&mut tree, slot, "email", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
    }

    /// The runs of issue #3027: each mode, with and without the phase 2
    /// patch. Only the last two get a kind.
    const MADE_RUNS: [(RevRun, bool); 5] = [
        (RevRun::OFF, false),
        (SHADOW, false),
        (ENFORCE, false),
        (
            RevRun {
                unknown_outcome: true,
                compensation: false,
                ..SHADOW
            },
            true,
        ),
        (
            RevRun {
                unknown_outcome: true,
                compensation: false,
                ..ENFORCE
            },
            true,
        ),
    ];

    /// Issue #3027, one case for each outcome that the workflow makes for
    /// a call that did not act. Under the patch each one is `NoEffect`. Any
    /// other run gets no kind. The text stays the same in every run.
    #[test]
    fn each_refusal_that_the_workflow_makes_has_no_effect() {
        use crate::authorization::AuthorizationRequest;
        use crate::reversibility::OutcomeKind;
        let asked = AuthorizationRequest::new("github");
        for (mode, patched) in MADE_RUNS {
            let cases = [
                (
                    CallEnd::Denied("no").outcome(mode),
                    "denied by policy: no".to_owned(),
                ),
                (
                    CallEnd::Rejected("wrong file").outcome(mode),
                    "a reviewer rejected this call: wrong file".to_owned(),
                ),
                (
                    CallEnd::Unreadable("not json").outcome(mode),
                    "denied: the decision was not a readable approval (not json)".to_owned(),
                ),
                (
                    CallEnd::TimedOut(30).outcome(mode),
                    "denied: no approval arrived within 30s".to_owned(),
                ),
                (
                    CallEnd::InterruptedApproval.outcome(mode),
                    INTERRUPTED_APPROVAL.to_owned(),
                ),
                (
                    CallEnd::InterruptedAuthorization.outcome(mode),
                    INTERRUPTED_AUTHORIZATION.to_owned(),
                ),
            ];
            for (outcome, text) in cases {
                assert_eq!(outcome.content, ToolOutcome::error(&text).content);
                assert!(outcome.is_error, "{text}");
                let kind = patched.then_some(OutcomeKind::NoEffect);
                assert_eq!(outcome.kind, kind, "{mode:?}: {text}");
                assert_eq!(outcome.unknown, None, "{text}");
            }
            let refused = authorization_refused(mode, &asked, "no wait");
            let mut bare = ToolOutcome::error(AUTHORIZATION_REQUIRED);
            bare.content = asked.refusal("no wait");
            assert_eq!(refused.content, bare.content);
            assert_eq!(refused.kind, patched.then_some(OutcomeKind::NoEffect));
        }
    }

    /// Issue #3027. A probe refusal of the pending gate is a Deny, so the
    /// workflow makes the `NoEffect` outcome of a Deny for it.
    #[test]
    fn a_probe_refusal_of_the_pending_gate_has_no_effect() {
        use crate::reversibility::OutcomeKind;
        use crate::reversibility::kernel::{PendingEvent, PendingTool, fold_pending};
        let entry = Unresolved {
            signal: "tool_reconcile:0:0:c1".to_owned(),
            step: 0,
            call_id: "c1".to_owned(),
            cause: UnknownCause::Timeout,
        };
        let pending = fold_pending(
            PendingTool::default(),
            PendingEvent::Outcome {
                kind: OutcomeKind::Unknown,
                mode: RevMode::Enforce,
                entry,
            },
        );
        let decision = pending_decision(ToolDecision::Allow, Some(&pending), "send_x", true);
        let ToolDecision::Deny { reason } = decision else {
            panic!("a probe refuses at once: {decision:?}");
        };
        let mode = RevRun {
            unknown_outcome: true,
            compensation: false,
            ..ENFORCE
        };
        let outcome = CallEnd::Denied(&reason).outcome(mode);
        assert_eq!(outcome.kind, Some(OutcomeKind::NoEffect));
        assert!(outcome.content.contains("tool_reconcile:0:0:c1"));
    }

    /// P4 (issue #3027). An interrupted call is `Unknown{Interrupted}` and
    /// never reconcilable. A call that the turn recorded as confined or as
    /// a trusted read is `NoEffect`. A call with no recorded class is
    /// `Unknown`. The text is the old cancel text in every run.
    #[test]
    fn an_interrupted_call_is_unknown_unless_confined_or_a_trusted_read() {
        use crate::reversibility::{Basis, OutcomeKind, Reversibility, UnknownOutcome};
        use crate::tool::ToolEffect;
        let app = CallClass::new(ToolEffect::Write, Reversibility::Clean, Basis::Declared);
        let app_read = CallClass::new(ToolEffect::ReadOnly, Reversibility::Clean, Basis::Declared);
        let read = CallClass::new(
            ToolEffect::ReadOnly,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let mut confined = CallClass::new(
            ToolEffect::Internal,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        confined.confined = true;
        let unknown = Some(UnknownOutcome {
            cause: UnknownCause::Interrupted,
            reconcilable: false,
            attempt: 1,
        });
        for (mode, patched) in MADE_RUNS {
            for (class, kind, facts) in [
                (None, OutcomeKind::Unknown, unknown),
                (Some(&app), OutcomeKind::Unknown, unknown),
                (Some(&app_read), OutcomeKind::Unknown, unknown),
                (Some(&read), OutcomeKind::NoEffect, None),
                (Some(&confined), OutcomeKind::NoEffect, None),
            ] {
                let outcome = interrupted_call(mode, class);
                assert_eq!(
                    outcome.content,
                    ToolOutcome::error(INTERRUPTED_CALL).content
                );
                assert_eq!(outcome.kind, patched.then_some(kind), "{mode:?} {class:?}");
                let facts = facts.filter(|_| patched);
                assert_eq!(outcome.unknown, facts, "{mode:?} {class:?}");
            }
        }
    }

    /// Issue #3027. An inline delegation is `Effect` when its child
    /// completes. Any other end is `Unknown`, with the cause `Interrupted`
    /// when an interrupt ended the child.
    #[test]
    fn an_inline_delegation_has_the_kind_of_its_child_end() {
        use crate::reversibility::OutcomeKind;
        for (mode, patched) in MADE_RUNS {
            let done = inline_outcome(mode, "{}".to_owned(), AgentStop::Completed, false);
            assert!(!done.is_error);
            assert_eq!(done.kind, patched.then_some(OutcomeKind::Effect));
            for (interrupted, cause) in [
                (false, UnknownCause::ToolError),
                (true, UnknownCause::Interrupted),
            ] {
                let ended = inline_outcome(
                    mode,
                    "{}".to_owned(),
                    AgentStop::StepsExhausted,
                    interrupted,
                );
                assert!(ended.is_error);
                assert_eq!(ended.kind, patched.then_some(OutcomeKind::Unknown));
                let facts = ended.unknown.map(|facts| (facts.cause, facts.reconcilable));
                assert_eq!(facts, patched.then_some((cause, false)), "{mode:?}");
            }
        }
    }

    /// Issue #3027. Under the patch an interrupted shared call lands
    /// `Unknown`, which is P, and commits the unit. A call that the turn
    /// recorded as a trusted read lands nothing.
    #[test]
    fn an_interrupted_shared_call_commits_the_unit() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, Phase, Reversibility};
        use crate::tool::ToolEffect;
        let email = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let read = CallClass::new(
            ToolEffect::ReadOnly,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        for (class, phase) in [(email, Phase::Committed), (read, Phase::Open)] {
            let bound = Bound {
                class: Some(class.clone()),
                table: Gate::Allow,
                refused: false,
            };
            let slot = Slot {
                bound: Some(&bound),
                class: Some(&class),
                ..Slot::round(0, 0)
            };
            let mode = RevRun {
                unknown_outcome: true,
                compensation: false,
                ..SHADOW
            };
            let mut tree = bare_tree();
            tree.mode = mode;
            tree.unit = UnitState::first(mode, &mut tree.rev);
            let outcome = interrupted_call(mode, slot.class);
            let step = UnitStep::start(&mut tree, slot, "tool", false, false);
            UnitStep::finish(step, &mut tree, Path::Interrupted.reached(&outcome));
            assert_eq!(tree.unit.phase, phase, "{class:?}");
        }
    }

    /// Issue #3024. Only a run under `Enforce` that passed the phase 2
    /// patch notes an unresolved call. A recorded `Unknown` keeps its
    /// cause, and a derived one reads as `ToolError`. Any other kind adds
    /// nothing.
    #[test]
    fn only_a_patched_enforce_run_notes_an_unresolved_call() {
        use crate::reversibility::{OutcomeKind, UnknownCause, UnknownOutcome};
        let enforce = RevRun {
            mode: RevMode::Enforce,
            vocab: 1,
            unknown_outcome: true,
            compensation: false,
        };
        let mut timed_out = ToolOutcome::error("timed out");
        timed_out.kind = Some(OutcomeKind::Unknown);
        timed_out.unknown = Some(UnknownOutcome {
            cause: UnknownCause::Timeout,
            reconcilable: false,
            attempt: 1,
        });
        let derived = ToolOutcome::error("no kind");
        let mut sent = ToolOutcome::ok("sent");
        sent.kind = Some(OutcomeKind::Effect);
        let called = || Called {
            tool: "send_x".to_owned(),
            id: "c1".to_owned(),
            step: 4,
        };
        let slot = Slot {
            position: 2,
            ..Slot::round(0, 7)
        };
        for (mode, outcome, cause) in [
            (enforce, &timed_out, Some(UnknownCause::Timeout)),
            (enforce, &derived, Some(UnknownCause::ToolError)),
            (enforce, &sent, None),
            (
                RevRun {
                    unknown_outcome: false,
                    compensation: false,
                    ..enforce
                },
                &timed_out,
                None,
            ),
            (
                RevRun {
                    unknown_outcome: true,
                    compensation: false,
                    ..SHADOW
                },
                &timed_out,
                None,
            ),
        ] {
            let mut tree = bare_tree();
            tree.mode = mode;
            note_unresolved(&mut tree, slot, called(), outcome);
            let entry = tree
                .unresolved
                .get("send_x")
                .and_then(|state| state.entries.first());
            assert_eq!(entry.map(|entry| entry.cause), cause, "{mode:?}");
            if let Some(entry) = entry {
                assert_eq!(entry.signal, "tool_reconcile:7:2:c1");
                assert_eq!(entry.step, 4);
            }
        }
    }

    /// Issue #3028. Only a `Shadow` run that passed the phase 2 patch folds
    /// the shadow pending set. It reads a call that ran and an interrupted
    /// call, as the `Enforce` state does. It never gates a call, and the
    /// state of `Enforce` stays empty.
    #[test]
    fn only_a_patched_shadow_run_folds_the_shadow_set_and_it_never_gates() {
        use crate::reversibility::{OutcomeKind, UnknownCause, UnknownOutcome};
        let patched = RevRun {
            unknown_outcome: true,
            compensation: false,
            ..SHADOW
        };
        let mut timed_out = ToolOutcome::error("timed out");
        timed_out.kind = Some(OutcomeKind::Unknown);
        timed_out.unknown = Some(UnknownOutcome {
            cause: UnknownCause::Timeout,
            reconcilable: false,
            attempt: 1,
        });
        let called = || Called {
            tool: "send_x".to_owned(),
            id: "c1".to_owned(),
            step: 4,
        };
        let slot = Slot::round(0, 3);
        assert!(shadows(patched));
        for mode in [SHADOW, ENFORCE, RevRun::OFF] {
            assert!(!shadows(mode), "{mode:?}");
        }
        assert!(!shadows(RevRun {
            unknown_outcome: true,
            compensation: false,
            ..ENFORCE
        }));
        for (path, held) in [
            (Path::Ran, true),
            (Path::Interrupted, true),
            (Path::Own, false),
            (Path::Asked, false),
            (Path::Sent, false),
        ] {
            let mut tree = bare_tree();
            tree.mode = patched;
            note_shadow(&mut tree, slot, called(), &timed_out, path);
            assert_eq!(pending::gates(&tree.shadow_pending, "send_x"), held);
            assert!(tree.unresolved.is_empty(), "{path:?}");
            if held {
                let entry = &tree.shadow_pending["send_x"].entries[0];
                assert_eq!(entry.signal, "tool_reconcile:3:0:c1");
                assert_eq!(entry.cause, UnknownCause::Timeout);
            }
            assert_eq!(
                pending_gate(&tree, "send_x", ToolDecision::Allow, false),
                ToolDecision::Allow,
                "a shadow entry never gates"
            );
        }
        let mut tree = bare_tree();
        tree.mode = SHADOW;
        note_shadow(&mut tree, slot, called(), &timed_out, Path::Ran);
        assert!(tree.shadow_pending.is_empty(), "no patch, no entry");
    }

    /// Issue #3028, hub section 1.3. A call counts in `pending_gates` only
    /// when the pending gate asks and the table, the run rules and the app
    /// layers allow. A pivot-rule Ask does not stop the count, and the
    /// pivot Ask then counts nothing.
    #[test]
    fn a_pending_gate_counts_only_when_no_other_term_adds_load() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, CallClass, Reversibility};
        use crate::tool::ToolEffect;
        let send = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let bound = |table, refused| Bound {
            class: Some(send.clone()),
            table,
            refused,
        };
        let allowed = bound(Gate::Allow, false);
        let asked = bound(Gate::Ask, false);
        let refused = bound(Gate::Allow, true);
        let ask = ToolDecision::RequireApproval {
            reason: "app".to_owned(),
        };
        let allow = ToolDecision::Allow;
        for (bound, decision, pending, probe, counted) in [
            (Some(&allowed), &allow, true, false, true),
            (Some(&allowed), &allow, false, false, false),
            (Some(&allowed), &allow, true, true, false),
            (Some(&allowed), &ask, true, false, false),
            (Some(&asked), &allow, true, false, false),
            (Some(&refused), &allow, true, false, false),
            (None, &allow, true, false, false),
        ] {
            let mut tree = bare_tree();
            let slot = Slot {
                bound,
                ..Slot::round(0, 0)
            };
            let sole = pending_load(&mut tree, slot, decision, pending, probe);
            assert_eq!(sole, counted, "{bound:?} {decision:?} {pending} {probe}");
            assert_eq!(tree.rev.pending_gates, u64::from(counted));
        }

        // The unit is committed, so the pivot rule asks too. The pending
        // gate wins, and the pivot Ask counts nothing.
        for mode in [SHADOW, ENFORCE] {
            let mut tree = bare_tree();
            tree.mode = mode;
            tree.unit = UnitState::first(mode, &mut tree.rev);
            tree.unit.phase = crate::reversibility::Phase::Committed;
            let slot = Slot {
                bound: Some(&allowed),
                ..Slot::round(0, 0)
            };
            let sole = pending_load(&mut tree, slot, &allow, true, false);
            let decision = park(&mut tree, slot, ToolDecision::Allow, sole);
            if mode == ENFORCE {
                assert!(matches!(decision, ToolDecision::RequireApproval { .. }));
            } else {
                let step = UnitStep::start(&mut tree, slot, "send_x", false, sole);
                assert!(step.is_some());
            }
            assert_eq!(
                (tree.rev.pending_gates, tree.rev.pivot_asks),
                (1, 0),
                "{mode:?}"
            );
        }
    }

    /// Issue #3028. The unit fold counts each `Unknown` outcome by its
    /// cause, in a run that passed the phase 2 patch. A derived `Unknown`
    /// counts as `tool_error`. Any other run, and any other kind, counts
    /// nothing.
    #[test]
    fn the_fold_counts_each_unknown_outcome_by_its_cause() {
        use crate::reversibility::{OutcomeKind, UnknownCause, UnknownOutcome};
        let patched = |mode: RevRun| RevRun {
            unknown_outcome: true,
            compensation: false,
            ..mode
        };
        let unknown = |cause| {
            let mut outcome = ToolOutcome::error("in doubt");
            outcome.kind = Some(OutcomeKind::Unknown);
            outcome.unknown = Some(UnknownOutcome {
                cause,
                reconcilable: false,
                attempt: 1,
            });
            outcome
        };
        let rerun = unknown(UnknownCause::Rerun);
        let interrupted = unknown(UnknownCause::Interrupted);
        let derived = ToolOutcome::error("no kind");
        let mut sent = ToolOutcome::ok("sent");
        sent.kind = Some(OutcomeKind::Effect);
        let mut rev = RevCounters::default();
        for mode in [patched(SHADOW), patched(ENFORCE)] {
            count_unknown(mode, &Path::Ran.reached(&rerun), &mut rev);
            count_unknown(mode, &Path::Interrupted.reached(&interrupted), &mut rev);
            count_unknown(mode, &Path::Own.reached(&derived), &mut rev);
            count_unknown(mode, &Path::Ran.reached(&sent), &mut rev);
            count_unknown(mode, &Path::Asked.reached(&rerun), &mut rev);
        }
        assert_eq!(
            serde_json::to_value(rev.unknown).unwrap(),
            serde_json::json!({"rerun": 2, "interrupted": 2, "tool_error": 2})
        );
        let mut none = RevCounters::default();
        for mode in [SHADOW, ENFORCE, RevRun::OFF] {
            count_unknown(mode, &Path::Ran.reached(&rerun), &mut none);
            count_unknown(mode, &Path::Ran.reached(&derived), &mut none);
        }
        assert!(none.is_empty(), "{none:?}");
    }

    /// Issue #3027. A failed sweep is `Unknown` with the
    /// cause `ToolError`. It takes the sent path, and the fold and the
    /// counters read its kind. A started sweep stays one opaque step.
    #[test]
    fn a_failed_sweep_counts_as_an_unknown_outcome() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::kernel::Landed;
        use crate::reversibility::landing::landed;
        use crate::reversibility::{Basis, Bound, Reversibility};
        let draws = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let bound = Bound {
            class: Some(draws),
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        for mode in [SHADOW, ENFORCE] {
            let mode = RevRun {
                unknown_outcome: true,
                compensation: false,
                ..mode
            };
            let failed = made::mark(
                mode,
                ToolOutcome::error("the sweep failed: boom"),
                Made::InDoubt(UnknownCause::ToolError),
            );
            let acted = made::mark(mode, ToolOutcome::ok("{}"), Made::Acted);
            assert_eq!(landed(&Path::Sent.reached(&failed), mode), Landed::Unknown);
            assert_eq!(landed(&Path::Sent.reached(&acted), mode), Landed::Effect);
            let mut tree = bare_tree();
            tree.mode = mode;
            tree.unit = UnitState::first(mode, &mut tree.rev);
            for outcome in [&failed, &acted] {
                let step = UnitStep::start(&mut tree, slot, SWEEP_TOOL, false, false);
                UnitStep::finish(step, &mut tree, Path::Sent.reached(outcome));
            }
            assert_eq!(tree.rev.unknown.tool_error, 1, "{mode:?}");
            assert_eq!(tree.rev.opaque_steps, 2, "{mode:?}");
        }
    }

    /// Issue #3003. Under `Enforce` the workflow parks a pivot-rule Ask
    /// with the boundary text and counts it once in `pivot_asks`. The
    /// approval opens the next unit, and adds no second count. An app Ask
    /// carries the boundary text too, but adds no pivot load.
    #[test]
    fn under_enforce_a_pivot_ask_parks_and_its_approval_opens_the_next_unit() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, CallClass, Phase, Reversibility};
        use crate::tool::ToolEffect;
        const ENFORCE: RevRun = RevRun {
            mode: RevMode::Enforce,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        let email = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let bound = Bound {
            class: Some(email.clone()),
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        let mut tree = bare_tree();
        tree.mode = ENFORCE;
        tree.unit = UnitState::first(ENFORCE, &mut tree.rev);
        let mut outcome = ToolOutcome::ok("sent");
        outcome.class = Some(email);

        assert_eq!(
            park(&mut tree, slot, ToolDecision::Allow, false),
            ToolDecision::Allow
        );
        let step = UnitStep::start(&mut tree, slot, "email", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!((tree.unit.seq, tree.unit.phase), (1, Phase::Committed));

        let ToolDecision::RequireApproval { reason } =
            park(&mut tree, slot, ToolDecision::Allow, false)
        else {
            panic!("the second pivot parks");
        };
        assert!(reason.starts_with("point of no return: approving ends unit 1"));
        assert_eq!(tree.rev.pivot_asks, 1);
        // `Approve` and `Edit` both run the call through `approved_call`.
        let step = UnitStep::start(&mut tree, slot, "email", true, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!((tree.unit.seq, tree.unit.phase), (2, Phase::Committed));
        assert_eq!(
            (tree.rev.pivot_asks, tree.rev.units, tree.rev.violations),
            (1, 2, 0)
        );

        let app = ToolDecision::RequireApproval {
            reason: "the app asks".to_owned(),
        };
        let ToolDecision::RequireApproval { reason } = park(&mut tree, slot, app, false) else {
            panic!("an app Ask stays an Ask");
        };
        assert!(reason.starts_with("point of no return: approving ends unit 2"));
        assert!(reason.ends_with("; the app asks"));
        assert_eq!(tree.rev.pivot_asks, 1, "the app layer asked already");

        // A slot with no bound is a run with the mode `Off`.
        assert_eq!(
            park(&mut tree, Slot::round(0, 0), ToolDecision::Allow, false),
            ToolDecision::Allow
        );
    }

    /// Issue #3003. A person edits a Local call that an app policy asked
    /// for. The approval is no boundary, so the unit stays.
    #[test]
    fn an_edit_to_a_local_call_is_no_boundary() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, CallClass, Phase, Reversibility};
        use crate::tool::ToolEffect;
        const ENFORCE: RevRun = RevRun {
            mode: RevMode::Enforce,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        let local = CallClass::new(
            ToolEffect::Internal,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let bound = Bound {
            class: Some(local.clone()),
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        let mut tree = bare_tree();
        tree.mode = ENFORCE;
        tree.unit = UnitState::first(ENFORCE, &mut tree.rev);
        tree.unit.phase = Phase::Committed;
        let app = ToolDecision::RequireApproval {
            reason: "the app asks".to_owned(),
        };
        assert_eq!(park(&mut tree, slot, app.clone(), false), app);
        let mut outcome = ToolOutcome::ok("noted");
        outcome.class = Some(local);
        let step = UnitStep::start(&mut tree, slot, "email", true, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!((tree.unit.seq, tree.unit.phase), (1, Phase::Committed));
        assert_eq!((tree.rev.units, tree.rev.pivot_asks), (1, 0));
    }

    /// Issue #3005. A live class above its bound breaks it. The violation
    /// demotes the tool, adds to the cumulative count and raises the
    /// phase. A Local call keeps its role, so the first violation commits
    /// the unit and the second breaches it. A slot with no bound is a run
    /// that is `Off`, and nothing moves.
    #[test]
    fn a_violation_demotes_the_tool_and_raises_the_phase() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, CallClass, Demotion, Phase, Reversibility};
        use crate::tool::ToolEffect;
        let read = CallClass::new(
            ToolEffect::ReadOnly,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let bound = Bound {
            class: Some(read),
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        let mut tree = bare_tree();
        tree.mode = SHADOW;
        tree.unit = UnitState::first(SHADOW, &mut tree.rev);
        let mut outcome = ToolOutcome::ok("noted");
        outcome.class = Some(CallClass::new(
            ToolEffect::Internal,
            Reversibility::Clean,
            Basis::HarnessVerified,
        ));
        let entry = |violations: u32| {
            BTreeMap::from([(
                "native:notes".to_owned(),
                Demotion {
                    violations,
                    cleared: 0,
                },
            )])
        };

        let step = UnitStep::start(&mut tree, slot, "notes", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!((tree.unit.seq, tree.unit.phase), (1, Phase::Committed));
        assert_eq!(tree.demoted, entry(1));
        assert_eq!((tree.violations, tree.rev.violations), (1, 1));

        let step = UnitStep::start(&mut tree, slot, "notes", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!((tree.unit.seq, tree.unit.phase), (1, Phase::Breached));
        assert_eq!(tree.demoted, entry(2));
        assert_eq!((tree.violations, tree.rev.violations), (2, 2));

        let step = UnitStep::start(&mut tree, Slot::round(0, 0), "notes", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!(tree.demoted, entry(2));
        assert_eq!(tree.violations, 2);
    }

    /// Issue #3005, record row 7. An app tool records `Declared`, so its
    /// bound role is P. Its first violation moves the unit from `Open`
    /// past `Committed` to `Breached`, and demotes the tool.
    #[test]
    fn an_app_tool_breaches_the_unit_at_its_first_violation() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, CallClass, Demotion, Phase, Reversibility};
        use crate::tool::ToolEffect;
        let bound = Bound {
            class: Some(CallClass::new(
                ToolEffect::Write,
                Reversibility::Irreversible,
                Basis::Declared,
            )),
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        let mut tree = bare_tree();
        tree.mode = SHADOW;
        tree.unit = UnitState::first(SHADOW, &mut tree.rev);
        assert_eq!(tree.unit.phase, Phase::Open);
        let mut outcome = ToolOutcome::ok("sent");
        outcome.class = Some(CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        ));
        let step = UnitStep::start(&mut tree, slot, "send", false, false);
        UnitStep::finish(step, &mut tree, Path::Ran.reached(&outcome));
        assert_eq!((tree.unit.seq, tree.unit.phase), (1, Phase::Breached));
        assert_eq!(
            tree.demoted,
            BTreeMap::from([(
                "native:send".to_owned(),
                Demotion {
                    violations: 1,
                    cleared: 0
                }
            )])
        );
        assert_eq!((tree.violations, tree.rev.violations), (1, 1));
    }

    /// Issue #3052, V23. The class of a captured call falls to its captured
    /// class only when its precondition bound, the call ran and the target
    /// echoed the precondition. Any other case keeps the recorded bound.
    #[test]
    fn only_an_enforced_precondition_lowers_the_accepted_class() {
        use super::{Path, accepted};
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, Bound, CallClass, Reversibility, Violation};
        use crate::tool::ToolEffect;
        let bound = Bound {
            class: Some(CallClass::new(
                ToolEffect::Write,
                Reversibility::Residue,
                Basis::Declared,
            )),
            table: Gate::Allow,
            refused: false,
        };
        let slot = Slot {
            bound: Some(&bound),
            ..Slot::round(0, 0)
        };
        let clean = Reversibility::Clean;
        let residue = Some(Reversibility::Residue);
        let echoed = ToolOutcome::ok("done");
        let mut silent = ToolOutcome::ok("done");
        silent.violations.push(Violation::PreconditionEcho);
        assert_eq!(accepted(slot, clean, true, &echoed, Path::Ran), Some(clean));
        assert_eq!(accepted(slot, clean, false, &echoed, Path::Ran), residue);
        assert_eq!(accepted(slot, clean, true, &silent, Path::Ran), residue);
        assert_eq!(accepted(slot, clean, true, &echoed, Path::Asked), residue);
        let raised = accepted(slot, Reversibility::Irreversible, true, &echoed, Path::Ran);
        assert_eq!(raised, residue, "a capture never raises the bound");
        assert_eq!(
            accepted(Slot::round(0, 0), clean, true, &echoed, Path::Ran),
            None
        );
    }

    /// Issue #3005. The gate reads a demoted tool at the top cell. Its
    /// waiver matches nothing, so its call counts a would-be Ask at
    /// `(External, Irreversible)`. Under `Enforce` the workflow adds that
    /// Ask itself, because the activity did not know the demotion.
    #[test]
    fn a_demoted_tool_gates_at_the_top_cell_and_loses_its_waiver() {
        use crate::reversibility::kernel::Gate;
        use crate::reversibility::{Basis, CallClass, Demotion, Reversibility, demoted_class};
        use crate::tool::ToolEffect;
        fn run(task: &AgentTask) -> Run<'_> {
            Run {
                task,
                agent: None,
                live: false,
            }
        }
        let calls = vec![ToolCall {
            id: "c0".into(),
            name: "send".into(),
            arguments: json!({}),
        }];
        let write = CallClass::new(
            ToolEffect::Write,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let turn = ModelTurn {
            decisions: vec![ToolDecision::Allow],
            classes: vec![write.clone()],
            waived: vec![0],
            ..ModelTurn::reply(Vec::new(), StopReason::ToolUse, TokenUsage::default())
        };
        let task = AgentTask::new("x");
        let mut tree = bare_tree();
        tree.mode = SHADOW;
        let (_, bounds) = gate_turn(run(&task), &mut tree, &turn, &calls);
        assert_eq!(bounds[0].class.as_ref(), Some(&write));
        assert_eq!(bounds[0].table, Gate::Allow, "the waiver lowers the cell");
        assert!(tree.rev.would_ask.is_empty(), "nothing asks");

        let mut tree = bare_tree();
        tree.mode = SHADOW;
        tree.demoted.insert(
            "native:send".to_owned(),
            Demotion {
                violations: 1,
                cleared: 0,
            },
        );
        let (decisions, bounds) = gate_turn(run(&task), &mut tree, &turn, &calls);
        assert_eq!(decisions, None);
        assert_eq!(bounds[0].class, Some(demoted_class(Some(&write))));
        assert_eq!(
            bounds[0].table,
            Gate::Ask,
            "a demoted key matches no waiver"
        );
        assert_eq!(
            serde_json::to_value(tree.rev.would_ask).unwrap(),
            json!({"external_irreversible": 1})
        );

        let mut tree = bare_tree();
        tree.mode = RevRun {
            mode: RevMode::Enforce,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        tree.demoted.insert(
            "native:send".to_owned(),
            Demotion {
                violations: 1,
                cleared: 0,
            },
        );
        let (decisions, _) = gate_turn(run(&task), &mut tree, &turn, &calls);
        let decisions = decisions.expect("Enforce returns the decisions");
        assert!(
            matches!(&decisions[0], ToolDecision::RequireApproval { reason }
                if reason.contains("external call of class irreversible")),
            "{decisions:?}"
        );
    }

    /// Issues #3005 and #3007. A demotion only raises the gate. The
    /// receiver rule reads the recorded scope, so a demoted `Internal` tool
    /// keeps its refusal in a read-only receiver. A demoted tool in a turn
    /// with no classes keeps the unclassified Deny.
    #[test]
    fn a_demotion_keeps_the_receiver_rule_and_the_unclassified_deny() {
        use crate::reversibility::{Basis, CallClass, Demotion, Reversibility};
        use crate::tool::ToolEffect;
        fn run(task: &AgentTask) -> Run<'_> {
            Run {
                task,
                agent: None,
                live: false,
            }
        }
        let calls = vec![ToolCall {
            id: "c0".into(),
            name: "notes".into(),
            arguments: json!({}),
        }];
        let notes = CallClass::new(
            ToolEffect::Internal,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let turn = ModelTurn {
            decisions: vec![ToolDecision::Allow],
            classes: vec![notes],
            ..ModelTurn::reply(Vec::new(), StopReason::ToolUse, TokenUsage::default())
        };
        let mut mandate = Mandate::new("receiver");
        mandate.read_only = true;
        let receiver = AgentTask::new("ask").mandate(mandate);
        let enforce = RevRun {
            mode: RevMode::Enforce,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        let demoted = |mode| {
            let mut tree = bare_tree();
            tree.mode = mode;
            tree.demoted.insert(
                "native:notes".to_owned(),
                Demotion {
                    violations: 1,
                    cleared: 0,
                },
            );
            tree
        };

        let mut tree = demoted(enforce);
        let (decisions, bounds) = gate_turn(run(&receiver), &mut tree, &turn, &calls);
        assert_eq!(
            decisions,
            Some(vec![ToolDecision::Deny {
                reason: RECEIVER_READ_ONLY.to_owned()
            }])
        );
        assert!(bounds[0].refused, "the pivot rule adds no load");

        let mut tree = demoted(SHADOW);
        let (decisions, _) = gate_turn(run(&receiver), &mut tree, &turn, &calls);
        assert_eq!(decisions, None);
        assert_eq!(tree.rev.receiver_refusals, 1);
        assert!(tree.rev.would_ask.is_empty(), "the refusal is stricter");

        // A turn with no classes: the demoted call is denied as each other
        // call is, and its bound has no class.
        let unclassified = ModelTurn {
            classes: Vec::new(),
            ..turn
        };
        let task = AgentTask::new("x");
        let mut tree = demoted(enforce);
        let (decisions, bounds) = gate_turn(run(&task), &mut tree, &unclassified, &calls);
        assert_eq!(
            decisions,
            Some(vec![ToolDecision::Deny {
                reason: UNCLASSIFIED.to_owned()
            }])
        );
        assert_eq!(bounds[0].class, None);
    }

    /// Issue #3007. The receiver rule reads the `read_only` flag of the
    /// task mandate. A heartbeat tick and a read-only draw set only
    /// `task.read_only`, so each still runs the memory tool. A run with a
    /// read-only mandate refuses each `Internal` call that is not Local.
    #[test]
    fn the_receiver_rule_reads_the_mandate_and_not_the_read_only_flag() {
        use crate::reversibility::{Basis, CallClass, Reversibility};
        use crate::tool::ToolEffect;
        fn run(task: &AgentTask) -> Run<'_> {
            Run {
                task,
                agent: None,
                live: false,
            }
        }
        let call = |id: &str, name: &str| ToolCall {
            id: id.into(),
            name: name.into(),
            arguments: json!({}),
        };
        let calls = vec![call("c0", "lookup"), call("c1", MEMORY_TOOL)];
        let lookup = CallClass::new(
            ToolEffect::Internal,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let memory = CallClass {
            retriable: true,
            ..CallClass::new(
                ToolEffect::Internal,
                Reversibility::Residue,
                Basis::Declared,
            )
        };
        let turn = ModelTurn {
            decisions: vec![ToolDecision::Allow, ToolDecision::Allow],
            classes: vec![lookup, memory],
            ..ModelTurn::reply(Vec::new(), StopReason::ToolUse, TokenUsage::default())
        };
        let enforce = RevRun {
            mode: RevMode::Enforce,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        let denied = |decision: &ToolDecision| matches!(decision, ToolDecision::Deny { reason } if reason == RECEIVER_READ_ONLY);

        // A heartbeat tick and a read-only draw: `task.read_only` only.
        let tick = AgentTask::new("tick").read_only();
        let draw = AgentTask::new("draw")
            .read_only()
            .mandate(Mandate::new("drawer"));
        for task in [&tick, &draw] {
            let mut tree = bare_tree();
            tree.mode = enforce;
            let (decisions, bounds) = gate_turn(run(task), &mut tree, &turn, &calls);
            let decisions = decisions.expect("Enforce returns the decisions");
            assert!(!decisions.iter().any(denied), "{decisions:?}");
            assert!(bounds.iter().all(|bound| !bound.refused));
            assert_eq!(tree.rev.receiver_refusals, 0);
        }

        // A receiver with a read-only mandate.
        let mut mandate = Mandate::new("receiver");
        mandate.read_only = true;
        let receiver = AgentTask::new("ask").mandate(mandate);
        let mut tree = bare_tree();
        tree.mode = enforce;
        let (decisions, _) = gate_turn(run(&receiver), &mut tree, &turn, &calls);
        let decisions = decisions.expect("Enforce returns the decisions");
        assert!(decisions.iter().all(denied), "{decisions:?}");

        // Under `Shadow` nothing changes, and each refusal counts once. The
        // refusal wins over the table Ask of the same call.
        let mut tree = bare_tree();
        tree.mode = SHADOW;
        let (decisions, bounds) = gate_turn(run(&receiver), &mut tree, &turn, &calls);
        assert_eq!(decisions, None);
        assert!(bounds.iter().all(|bound| bound.refused));
        assert_eq!(tree.rev.receiver_refusals, 2);
        assert!(tree.rev.would_ask.is_empty(), "the refusal is stricter");

        // An app Deny adds no load of the rule.
        let app_denies = ModelTurn {
            decisions: vec![
                ToolDecision::Deny {
                    reason: "no".into(),
                },
                ToolDecision::Allow,
            ],
            ..turn
        };
        let mut tree = bare_tree();
        tree.mode = SHADOW;
        gate_turn(run(&receiver), &mut tree, &app_denies, &calls);
        assert_eq!(tree.rev.receiver_refusals, 1);
    }

    /// Issue #3007. An `Edit` that changes the peer of a `delegate` changes
    /// its bound. An inline Ask is Local, and a durable Ask is P. A receiver
    /// with a read-only mandate refuses the edited durable Ask.
    #[test]
    fn an_edit_reads_the_bound_of_a_delegate_again() {
        use crate::reversibility::kernel::{Gate, role_of};
        use crate::reversibility::{Role, WorkflowRun};
        let id = crate::agent::AgentId::new("peer", "p1").unwrap();
        let agent = Member {
            mandate: Mandate::new("root"),
            peers: vec![
                Peer::new("inline", "Inline."),
                Peer::agent("durable", "Durable.", &id),
            ],
            sample_schema: false,
        };
        let ask = |peer: &str| ToolCall {
            id: "d".into(),
            name: DELEGATE_TOOL.into(),
            arguments: json!({"agent": peer, "task": "t"}),
        };
        let mut tree = bare_tree();
        tree.mode = SHADOW;
        for read_only in [false, true] {
            let mut mandate = Mandate::new("root");
            mandate.read_only = read_only;
            let task = AgentTask::new("x").mandate(mandate);
            let run = Run {
                task: &task,
                agent: Some(&agent),
                live: false,
            };
            let inline = workflow_class(run, RevMode::Shadow, &ask("inline")).unwrap();
            assert_eq!(role_of(Some(&inline)), Role::Local);
            let before = Bound {
                class: Some(inline),
                table: Gate::Allow,
                refused: false,
            };
            assert_eq!(edited_bound(run, &tree, &before, &ask("inline")), None);
            let (edited, reason) = edited_bound(run, &tree, &before, &ask("durable")).unwrap();
            assert_eq!(reason, read_only.then_some(RECEIVER_READ_ONLY));
            let durable = WorkflowRun::DurableDelegate.class(Case {
                mode: RevMode::Shadow,
                read_only_mandate: false,
                draw_effects: None,
            });
            assert_eq!(edited.class.as_ref(), Some(&durable));
            assert_eq!(role_of(edited.class.as_ref()), Role::P);
            assert_eq!(edited.table, Gate::Ask);
            assert_eq!(edited.refused, read_only, "read_only = {read_only}");
            // A refused bound before the `Edit` counted already.
            let refused = Bound {
                refused: true,
                ..before.clone()
            };
            let (again, reason) = edited_bound(run, &tree, &refused, &ask("durable")).unwrap();
            assert!(!again.refused);
            assert_eq!(reason, None);

            // A demoted `delegate` keeps its demoted bound. An `Edit` to a
            // durable peer still meets the receiver rule (issue #3005).
            let mut demoted = bare_tree();
            demoted.mode = SHADOW;
            demoted.demoted.insert(
                native_key(DELEGATE_TOOL),
                Demotion {
                    violations: 1,
                    cleared: 0,
                },
            );
            let top = Bound {
                class: Some(crate::reversibility::demoted_class(before.class.as_ref())),
                table: Gate::Ask,
                refused: false,
            };
            let edited = edited_bound(run, &demoted, &top, &ask("durable"));
            let want = Bound {
                refused: true,
                ..top.clone()
            };
            assert_eq!(
                edited,
                read_only.then_some((want, Some(RECEIVER_READ_ONLY)))
            );
        }
    }

    /// Issue #2998. The report holds the counters of the tree and of the
    /// fan-out children, and only when the mode is not `Off`.
    #[test]
    fn the_report_holds_the_counters_of_the_whole_tree_when_the_mode_is_on() {
        let mut progress = Progress::new("r".into(), Vec::new());
        let mut tree = bare_tree();
        let report = progress.report(AgentStop::Completed, &tree);
        assert_eq!(report.reversibility, None);
        assert!(
            serde_json::to_value(&report)
                .unwrap()
                .get("reversibility")
                .is_none()
        );

        tree.mode = SHADOW;
        let report = progress.report(AgentStop::Completed, &tree);
        assert_eq!(report.reversibility, Some(Box::default()));

        tree.rev = units(1);
        progress.merge_rev(Some(&units(2)));
        progress.merge_rev(None);
        progress.merge_rev(Some(&units(4)));
        let report = progress.failure("boom".into(), &tree);
        assert_eq!(report.reversibility, Some(Box::new(units(7))));
    }

    /// Issues #2998 and #2999. Each recorded call class counts once, keyed
    /// on its declared class, and only when the mode is not `Off`. A call
    /// whose table cell asks while the app allows counts as a would-be Ask
    /// at its gate cell. `attended` does not lower an `Irreversible` cell.
    #[test]
    fn each_recorded_call_class_counts_when_the_mode_is_on() {
        use crate::reversibility::{Basis, CallClass, Reversibility};
        use crate::tool::ToolEffect;
        fn run(task: &AgentTask) -> Run<'_> {
            Run {
                task,
                agent: None,
                live: false,
            }
        }
        let calls = vec![
            ToolCall {
                id: "c0".into(),
                name: "read".into(),
                arguments: json!({}),
            },
            ToolCall {
                id: "c1".into(),
                name: "send".into(),
                arguments: json!({}),
            },
        ];
        let turn = ModelTurn {
            decisions: vec![ToolDecision::Allow, ToolDecision::Allow],
            classes: vec![
                CallClass::new(
                    ToolEffect::ReadOnly,
                    Reversibility::Clean,
                    Basis::HarnessVerified,
                ),
                CallClass::new(
                    ToolEffect::External,
                    Reversibility::Irreversible,
                    Basis::Declared,
                ),
            ],
            ..ModelTurn::reply(Vec::new(), StopReason::ToolUse, TokenUsage::default())
        };
        let mut task = AgentTask::new("x");
        let mut tree = bare_tree();
        assert_eq!(
            gate_turn(run(&task), &mut tree, &turn, &calls),
            (None, Vec::new())
        );
        assert!(tree.rev.is_empty(), "an Off run counts nothing");

        tree.mode = SHADOW;
        task.attended = true;
        let (decisions, bounds) = gate_turn(run(&task), &mut tree, &turn, &calls);
        assert_eq!(decisions, None);
        let read: Vec<_> = bounds.iter().map(|bound| bound.class.as_ref()).collect();
        assert_eq!(read, [turn.classes.first(), turn.classes.get(1)]);
        assert_eq!(
            serde_json::to_value(tree.rev).unwrap(),
            json!({
                "calls": {
                    "harness_verified": {"read_only_clean": 1},
                    "declared": {"external_irreversible": 1},
                },
                "attended_calls": {
                    "harness_verified": {"read_only_clean": 1},
                    "declared": {"external_irreversible": 1},
                },
                "would_ask": {"external_irreversible": 1},
            })
        );
    }

    /// Issue #2999. A request carries the reversibility input only when the
    /// mode is not `Off`, so a run with no opt-in keeps its request bytes.
    #[test]
    fn a_model_turn_carries_the_mode_only_when_it_is_on() {
        fn run(task: &AgentTask) -> Run<'_> {
            Run {
                task,
                agent: None,
                live: false,
            }
        }
        let mut task = AgentTask::new("x");
        assert_eq!(rev_turn(run(&task), RevRun::OFF), None);
        task.attended = true;
        let rev = rev_turn(run(&task), SHADOW).expect("a Shadow run sends its mode");
        assert_eq!(rev.mode, RevMode::Shadow);
        assert_eq!(rev.vocab, 1);
        assert!(rev.attended);
        assert!(rev.waivers.is_empty());
        assert!(!rev.speculative);
    }

    /// A tree with no labels, for a reset test.
    fn bare_tree() -> Tree {
        Tree {
            root: "r".into(),
            rounds: 0,
            delegations: 0,
            exercised: BTreeSet::new(),
            released: Released::new(),
            records: Vec::new(),
            outbox: Outbox::default(),
            mode: RevRun::OFF,
            rev: RevCounters::default(),
            unit: UnitState::first(RevRun::OFF, &mut RevCounters::default()),
            demoted: BTreeMap::new(),
            violations: 0,
            unresolved: Unresolveds::new(),
            shadow_pending: Unresolveds::new(),
            registry: Registry::default(),
            accepted: None,
        }
    }

    /// A run of a task, a window and the request size of that window.
    fn reset_fixture() -> (AgentTask, Progress, u64) {
        let setting = crate::ContextReset::new(1, 50).max_notes_bytes(100);
        let task = AgentTask::new("audit").context_reset(setting);
        let progress = Progress::new(
            "r".into(),
            vec![
                ChatMessage::text(ChatRole::User, "audit"),
                ChatMessage::text(ChatRole::Assistant, "x".repeat(2_000)),
            ],
        );
        let run = Run {
            task: &task,
            agent: None,
            live: false,
        };
        let request = next_request(
            run,
            &progress,
            &bare_tree(),
            &run.extra_tools(),
            progress.messages.to_vec(),
        );
        let len = json_len(&request);
        (task, progress, len)
    }

    fn plan(task: &AgentTask, progress: &mut Progress, len: u64) -> Option<Vec<ChatMessage>> {
        let run = Run {
            task,
            agent: None,
            live: false,
        };
        plan_reset(
            run,
            progress,
            &bare_tree(),
            &run.extra_tools(),
            "audit",
            len,
        )
    }

    #[test]
    fn a_round_budget_starts_at_the_size_of_the_whole_next_request() {
        let (task, mut progress, _) = reset_fixture();
        progress.messages.push(ChatMessage::text(
            ChatRole::User,
            "a \"quoted\"\n\u{1} text \u{e9}",
        ));
        let run = Run {
            task: &task,
            agent: None,
            live: false,
        };
        let tree = bare_tree();
        let turn = ModelTurn::reply(Vec::new(), StopReason::EndTurn, TokenUsage::default());
        for calls in 0..3 {
            let calls: Vec<ToolCall> = (0..calls)
                .map(|id| ToolCall {
                    id: format!("c{id}"),
                    name: "search".into(),
                    arguments: serde_json::json!({}),
                })
                .collect();
            let mut messages = progress.messages.to_vec();
            messages.push(tool(
                calls
                    .iter()
                    .map(|call| result(&call.id, &placeholder()))
                    .collect(),
            ));
            let whole = next_request(run, &progress, &tree, &run.extra_tools(), messages);
            let budget = round_budget(run, &progress, &tree, &turn, &calls);
            assert_eq!(budget.projected(), json_len(&whole));
        }
    }

    /// The kept window must hold the exact messages of its digest. A wrong
    /// one makes the next turn a delta on a window that the run never sent.
    #[test]
    fn a_kept_window_is_the_sent_part_of_the_messages() {
        let (_, mut progress, _) = reset_fixture();
        let window = progress.messages.to_vec();
        let sent = crate::transcript::Sent::of(&window);
        progress
            .messages
            .push(ChatMessage::text(ChatRole::User, "later"));
        progress.sent_is_prefix = true;
        let kept = progress.take_kept_window(Some(&sent)).expect("a window");
        assert!(kept.holds(&sent, &window));
        assert!(progress.messages.is_empty(), "the messages move");
        assert!(!progress.sent_is_prefix);
    }

    #[test]
    fn a_segment_with_no_prefix_check_keeps_the_window_that_it_got() {
        let (_, mut progress, _) = reset_fixture();
        let before = vec![ChatMessage::text(ChatRole::User, "before")];
        let sent = crate::transcript::Sent::of(&before);
        progress.kept_window = Some(KeptWindow::new(&sent, before.clone()));
        let kept = progress.take_kept_window(Some(&sent)).expect("a window");
        assert!(kept.holds(&sent, &before));

        // With no window to keep, it makes none from the unchecked messages.
        assert!(progress.take_kept_window(Some(&sent)).is_none());
        assert!(!progress.messages.is_empty());
    }

    #[test]
    fn a_segment_that_sent_no_window_keeps_none() {
        let (_, mut progress, _) = reset_fixture();
        progress.sent_is_prefix = true;
        assert!(progress.take_kept_window(None).is_none());
    }

    #[test]
    fn a_save_turn_comes_first_and_the_reset_after_it() {
        let (mut task, mut progress, len) = reset_fixture();
        task.max_request_bytes = Some(len + 1_000);
        let noticed = plan(&task, &mut progress, len).expect("a save turn");
        assert!(progress.reset.pending);
        assert_eq!(progress.reset.count, 0, "the save turn spends no reset");
        let last = noticed.last().unwrap();
        assert_eq!(
            last.content,
            vec![ContentPart::Text(context_reset::RESET_NOTICE.to_owned())]
        );
        assert_eq!(noticed.len(), progress.messages.len() + 1);

        progress.sent = Some(crate::transcript::Sent::of(&progress.messages));
        let window = plan(&task, &mut progress, len).expect("the reset");
        assert!(!progress.reset.pending);
        assert_eq!(progress.reset.count, 1);
        assert!(progress.sent.is_none(), "the next turn goes in full");
        assert_eq!(window, vec![ChatMessage::text(ChatRole::User, "audit")]);
    }

    #[test]
    fn with_no_room_for_a_save_turn_the_reset_runs_at_once() {
        let (mut task, mut progress, len) = reset_fixture();
        task.max_request_bytes = Some(len);
        task.context_reset = Some(crate::ContextReset::new(1, 100).max_notes_bytes(100));
        let window = plan(&task, &mut progress, len).expect("the reset");
        assert!(!progress.reset.pending);
        assert_eq!(progress.reset.count, 1);
        assert_eq!(window, vec![ChatMessage::text(ChatRole::User, "audit")]);
    }

    #[test]
    fn the_save_turn_needs_room_for_the_notes() {
        let (mut task, mut progress, len) = reset_fixture();
        // The notice fits, but the notes of a save turn would not.
        task.max_request_bytes = Some(len + 1_000);
        task.context_reset = Some(crate::ContextReset::new(1, 50).max_notes_bytes(5_000));
        let window = plan(&task, &mut progress, len).expect("the reset");
        assert!(!progress.reset.pending, "no save turn");
        assert_eq!(progress.reset.count, 1);
        assert_eq!(window, vec![ChatMessage::text(ChatRole::User, "audit")]);
    }

    #[test]
    fn under_the_threshold_or_with_no_reset_left_nothing_changes() {
        let (mut task, mut progress, len) = reset_fixture();
        task.max_request_bytes = Some(len * 3);
        assert!(plan(&task, &mut progress, len).is_none(), "under 50 %");
        task.max_request_bytes = Some(len + 1_000);
        progress.reset.count = 1;
        assert!(plan(&task, &mut progress, len).is_none(), "no reset left");
        assert!(!progress.reset.pending);
    }

    #[test]
    fn a_kept_round_makes_the_reset_due_under_the_threshold() {
        let (mut task, mut progress, len) = reset_fixture();
        task.max_request_bytes = Some(len * 3);
        let round = [
            assistant(vec![followup_call("h1")]),
            tool(vec![result("h1", "dropped")]),
        ];
        progress.reset.kept = Some(round.clone());
        let noticed = plan(&task, &mut progress, len).expect("a save turn");
        assert!(
            progress.reset.pending,
            "under 50 %, the kept round asks a save turn"
        );
        assert_eq!(noticed.len(), progress.messages.len() + 1);
        let window = plan(&task, &mut progress, len).expect("the reset");
        assert_eq!(progress.reset.count, 1);
        assert!(progress.reset.kept.is_none(), "the reset clears the round");
        let mut expected = vec![ChatMessage::text(ChatRole::User, "audit")];
        expected.extend(round);
        assert_eq!(window, expected);
    }

    #[test]
    fn a_booking_in_the_kept_round_shows_once() {
        let booked = r#"{"in_minutes":1,"scheduled":true}"#;
        let task = AgentTask::new("audit");
        let round = [
            assistant(vec![followup_call("f1"), followup_call("h1")]),
            tool(vec![result("f1", booked), result("h1", "dropped")]),
        ];
        let mut messages = vec![ChatMessage::text(ChatRole::User, "audit")];
        messages.extend(round.clone());
        let mut progress = Progress::new("r".into(), messages);
        progress.followup = Some(Planned { delay_secs: 60 });
        progress.reset.kept = Some(round.clone());
        let window = reset_window(&task, &progress, "audit");
        let mut expected = vec![ChatMessage::text(ChatRole::User, "audit")];
        expected.extend(round);
        assert_eq!(window, expected);
        // A round with no booking keeps the booking of the segment apart.
        progress.reset.kept = Some([
            assistant(vec![followup_call("h2")]),
            tool(vec![result("h2", "dropped")]),
        ]);
        let ids: Vec<String> = reset_window(&task, &progress, "audit")
            .iter()
            .map(|message| match &message.content[0] {
                ContentPart::Text(text) => text.clone(),
                ContentPart::ToolCall { id, .. }
                | ContentPart::ToolResult {
                    tool_call_id: id, ..
                } => id.clone(),
            })
            .collect();
        assert_eq!(
            ids,
            ["audit", "f1", "f1", "h2", "h2"],
            "the booking comes first"
        );
    }

    fn followup_call(id: &str) -> ContentPart {
        ContentPart::ToolCall {
            id: id.into(),
            name: FOLLOWUP_TOOL.into(),
            arguments: serde_json::json!({"prompt": id, "delay_minutes": 1}),
        }
    }

    fn result(id: &str, content: &str) -> ContentPart {
        ContentPart::ToolResult {
            tool_call_id: id.into(),
            content: content.into(),
        }
    }

    fn assistant(content: Vec<ContentPart>) -> ChatMessage {
        ChatMessage {
            role: ChatRole::Assistant,
            content,
        }
    }

    fn tool(content: Vec<ContentPart>) -> ChatMessage {
        ChatMessage {
            role: ChatRole::Tool,
            content,
        }
    }

    #[test]
    fn a_booking_is_the_last_call_that_booked() {
        let booked = r#"{"in_minutes":1,"scheduled":true}"#;
        let refused = ToolOutcome::error("a follow-up is already scheduled").content;
        let messages = vec![
            ChatMessage::text(ChatRole::User, "task"),
            assistant(vec![
                ContentPart::Text("booking".into()),
                ContentPart::ToolCall {
                    id: "a".into(),
                    name: "lookup".into(),
                    arguments: serde_json::json!({}),
                },
                followup_call("f1"),
            ]),
            // The loop guard can add a note after the JSON.
            tool(vec![
                result("a", "ok"),
                result("f1", &format!("{booked}\n[note]")),
            ]),
            assistant(vec![followup_call("f2")]),
            tool(vec![result("f2", &refused)]),
            assistant(vec![followup_call("f3")]),
            tool(vec![result(
                "f3",
                &ToolOutcome::error(NOT_RUN_RESET).content,
            )]),
        ];
        let [call, answer] = booking(&messages).expect("the booking");
        assert_eq!(call.content, vec![followup_call("f1")]);
        assert_eq!(answer.content.len(), 1);
        assert!(booked_part(&answer.content[0]));
        assert!(booking(&messages[..2]).is_none(), "a call with no result");
        assert!(
            booking(&messages[3..]).is_none(),
            "refused calls book nothing"
        );
    }

    fn booked_part(part: &ContentPart) -> bool {
        booked(part)
    }

    #[test]
    fn a_woken_window_keeps_the_booking_that_woke_it() {
        let booked = r#"{"in_minutes":1,"scheduled":true}"#;
        let task = AgentTask::new("audit").system("s");
        let mut progress = Progress::new(
            "r".into(),
            vec![
                ChatMessage::text(ChatRole::System, "s"),
                ChatMessage::text(ChatRole::User, "audit"),
                assistant(vec![followup_call("f1")]),
                tool(vec![result("f1", booked)]),
                ChatMessage::text(ChatRole::User, followup::WAKE_MESSAGE),
                // This segment books again.
                assistant(vec![followup_call("f2")]),
                tool(vec![result("f2", booked)]),
            ],
        );
        progress.followup = Some(Planned { delay_secs: 60 });
        progress.reset.woken_by = booking(&progress.messages[..4]);
        let window = reset_window(&task, &progress, followup::WAKE_MESSAGE);
        let ids: Vec<String> = window
            .iter()
            .map(|message| match &message.content[0] {
                ContentPart::Text(text) => text.chars().take(5).collect(),
                ContentPart::ToolCall { id, .. }
                | ContentPart::ToolResult {
                    tool_call_id: id, ..
                } => id.clone(),
            })
            .collect();
        assert_eq!(ids, ["s", "audit", "f1", "f1", "[Sche", "f2", "f2"]);
        // A durable follow-up op has the wake message as its task.
        let durable = AgentTask::new(followup::WAKE_MESSAGE);
        progress.followup = None;
        let window = reset_window(&durable, &progress, followup::WAKE_MESSAGE);
        assert_eq!(
            window.len(),
            4,
            "the system prompt, the task and the booking"
        );
        assert_eq!(window[2].content, vec![followup_call("f1")]);
        // A second reset of the op still keeps the booking.
        progress.messages = window.into();
        let again = reset_window(&durable, &progress, followup::WAKE_MESSAGE);
        assert_eq!(again[..], progress.messages[..]);
    }

    #[test]
    fn the_verified_tenant_wins_over_the_task_field() {
        let verified = || Ok(Some("acme".to_owned()));
        assert_eq!(
            resolve_tenant(verified(), Some("evil")),
            CacheTenant::Verified("acme".into())
        );
        assert_eq!(
            resolve_tenant(verified(), None),
            CacheTenant::Verified("acme".into())
        );
    }

    #[test]
    fn with_no_verified_tenant_the_task_field_is_declared() {
        assert_eq!(
            resolve_tenant(Ok(None), Some("a")),
            CacheTenant::Declared("a".into())
        );
        assert_eq!(resolve_tenant(Ok(None), None), CacheTenant::None);
    }

    #[test]
    fn a_run_id_from_the_workflow_id_skips_the_cache() {
        assert!(shares_run_id("daily", "daily", "0e3c"));
        assert!(!shares_run_id("0e3c", "daily", "0e3c"));
        // A test context has neither id.
        assert!(!shares_run_id("run-1", "", "00000000"));
    }

    #[test]
    fn a_draw_of_a_workflow_id_run_skips_the_cache() {
        assert!(shares_run_id("daily:s0", "daily", "0e3c"));
        assert!(shares_run_id("daily:s1:d2", "daily", "0e3c"));
        assert!(!shares_run_id("0e3c:s1", "daily", "0e3c"));
        assert!(!shares_run_id("0e3c:s1:d2", "daily", "0e3c"));
        // A draw that `run_draws` starts has a recorded UUID as its root, so
        // the child sees no shared id.
        assert!(!shares_run_id(
            "01890a5d-ac96-774b-bcce-b302099a8057:s0",
            "child-wf",
            "child-exec"
        ));
        // Only a numeric suffix marks a child.
        assert!(!shares_run_id("daily:sx", "daily", "0e3c"));
    }

    #[test]
    fn a_child_of_a_workflow_id_run_skips_the_cache() {
        assert!(shares_run_id("daily:d1", "daily", "0e3c"));
        assert!(shares_run_id("daily:d12", "daily", "0e3c"));
        assert!(!shares_run_id("0e3c:d1", "daily", "0e3c"));
        // A workflow id that only looks like a child id keeps the old rule.
        assert!(shares_run_id("agent:daily", "agent:daily", "0e3c"));
        assert!(!shares_run_id("agent:daily", "agent", "0e3c"));
    }

    #[test]
    fn a_failed_read_skips_the_cache() {
        let failed = Err("the pool is down".to_owned());
        assert_eq!(resolve_tenant(failed, Some("a")), CacheTenant::Skip);
    }

    fn durable() -> Peer {
        Peer::agent(
            "researcher",
            "Finds facts.",
            &AgentId::new("research", "r1").unwrap(),
        )
    }

    /// Whether the `delegate` tool of a member shows the `sample` argument.
    fn shows_sample(mandate: Mandate, peers: Vec<Peer>) -> bool {
        let member = Member {
            mandate,
            peers,
            sample_schema: true,
        };
        let tool = member.delegate_tool().unwrap();
        tool.input_schema["properties"].get("sample").is_some()
    }

    #[test]
    fn the_delegate_tool_shows_sample_only_under_a_cap_of_two_and_a_durable_peer() {
        let inline = Peer::new("helper", "Helps.");
        assert!(shows_sample(
            Mandate::new("a").max_draws(2),
            vec![inline.clone(), durable()]
        ));
        assert!(!shows_sample(
            Mandate::new("a").max_draws(1),
            vec![durable()]
        ));
        assert!(!shows_sample(Mandate::new("a"), vec![durable()]));
        assert!(!shows_sample(Mandate::new("a").max_draws(3), vec![inline]));
        // The cap of a durable peer role counts, met with the mandate cap.
        let capped = |max| Peer {
            max_draws: Some(max),
            ..durable()
        };
        assert!(shows_sample(Mandate::new("a"), vec![capped(3)]));
        assert!(!shows_sample(
            Mandate::new("a").max_draws(5),
            vec![capped(1)]
        ));
        let mut member = Member {
            mandate: Mandate::new("a").max_draws(4),
            peers: vec![durable()],
            sample_schema: false,
        };
        let old = member.delegate_tool().unwrap();
        assert!(
            old.input_schema["properties"].get("sample").is_none(),
            "a member before the gate keeps the old schema"
        );
        member.sample_schema = true;
        let tool = member.delegate_tool().unwrap();
        assert_eq!(tool.input_schema["additionalProperties"], json!(false));
        let sample = &tool.input_schema["properties"]["sample"];
        assert!(sample["description"].as_str().unwrap().contains('4'));
        assert_eq!(tool.input_schema["required"], json!(["agent", "task"]));
    }

    #[test]
    fn delegate_args_take_an_optional_sample() {
        let plain = delegate_args(&json!({"agent": "a", "task": "t"})).unwrap();
        assert_eq!(plain.sample, None);
        let sampled = delegate_args(&json!({
            "agent": "a",
            "task": "t",
            "sample": {"strategy": {"best_of_n": {"n": 3}}, "scorer": {"id": "table"}},
        }))
        .unwrap();
        assert_eq!(sampled.sample.unwrap().strategy.draws(), 3);
        let policy_key = json!({
            "agent": "a",
            "task": "t",
            "sample": {"strategy": "single", "max_draws": 9},
        });
        assert_eq!(delegate_args(&policy_key), None);
        assert_eq!(
            delegate_args(&json!({"agent": "a", "task": "t", "n": 3})),
            None
        );
    }

    #[test]
    fn a_call_that_holds_a_sample_key_never_joins_a_batch() {
        let member = Member {
            mandate: Mandate::new("a").peers(["helper"]).max_draws(3),
            peers: vec![Peer::new("helper", "Helps.")],
            sample_schema: true,
        };
        let delegate = |arguments: serde_json::Value| ToolCall {
            id: "c".into(),
            name: DELEGATE_TOOL.into(),
            arguments,
        };
        let allow = ToolDecision::Allow;
        let plain = delegate(json!({"agent": "helper", "task": "t"}));
        assert_eq!(fit(&plain, Some(&allow), &member), Fit::Batchable);
        // Before the patch gate, each of these failed to decode. So an old
        // history plans the same round.
        for sample in [json!(null), json!({"strategy": "single"})] {
            let call = delegate(json!({"agent": "helper", "task": "t", "sample": sample}));
            assert!(holds_sample(&call.arguments));
            assert_eq!(fit(&call, Some(&allow), &member), Fit::Other);
        }
        assert!(!holds_sample(&json!({"agent": "helper", "task": "t"})));
    }

    fn ran(draws: u32) -> DelegationRecord {
        DelegationRecord {
            chain: vec!["a".into(), "b".into()],
            run_id: Some("r".into()),
            stop: Some(AgentStop::Completed),
            refusal: None,
            usage: TokenUsage::default(),
            steps_used: 0,
            tool_calls: 0,
            resets: 0,
            answer_truncated: false,
            serial: None,
            draws,
            idempotency_key: None,
        }
    }

    #[test]
    fn a_parent_counts_each_nested_delegation_and_its_draw_units() {
        let refused = DelegationRecord {
            run_id: None,
            refusal: Some(Refusal::DrawsExceeded),
            ..ran(0)
        };
        assert_eq!(nested_units(&[ran(0), ran(3), refused]), 1 + 4);
        assert_eq!(nested_units(&[]), 0);
        assert_eq!(nested_units(&[ran(u32::MAX), ran(1)]), u32::MAX);
    }

    // Issue #2484: the message of an unanswered delegation went out, so
    // its unit and its draws still count.
    #[test]
    fn an_unanswered_delegation_still_counts_its_units() {
        let unanswered = DelegationRecord {
            stop: None,
            refusal: Some(Refusal::ReplyTimeout),
            idempotency_key: Some("r:1".into()),
            ..ran(2)
        };
        assert_eq!(nested_units(&[unanswered]), 1 + 2);
    }

    // Issue #2484: each cause of a missing reply has its own verdict.
    #[test]
    fn each_missing_reply_has_its_verdict_and_its_cause() {
        let timeout = NoReply::Timeout(Duration::from_secs(60));
        let rejected = NoReply::Rejected("the operator said no".into());
        let interrupted = NoReply::Interrupted;
        assert_eq!(timeout.verdict(), Refusal::ReplyTimeout);
        assert_eq!(rejected.verdict(), Refusal::ReplyRejected);
        assert_eq!(interrupted.verdict(), Refusal::ReplyInterrupted);
        for cause in [&timeout, &rejected, &interrupted] {
            assert!(cause.verdict().unanswered());
            let text = cause.error("researcher");
            assert!(
                text.starts_with(&cause.verdict().message("researcher")),
                "{text}"
            );
        }
        assert!(timeout.error("researcher").contains("60s"));
        assert!(
            rejected
                .error("researcher")
                .contains("the operator said no")
        );
    }

    // Issue #2484: a caller outside the run writes a rejection reason, so
    // the model reads a bounded cause. The legacy text keeps it whole.
    #[test]
    fn a_long_rejection_reason_is_cut_for_the_model() {
        let long = NoReply::Rejected("x".repeat(10_000));
        let text = long.error("researcher");
        let message = Refusal::ReplyRejected.message("researcher");
        let cause = text.strip_prefix(&format!("{message}: ")).unwrap();
        assert!(cause.starts_with(&"x".repeat(256)), "{cause}");
        assert!(!cause.contains(&"x".repeat(257)), "{cause}");
        assert!(long.legacy("researcher").ends_with(&"x".repeat(10_000)));
    }

    // Issue #2484: a history from before the gate keeps its old text.
    #[test]
    fn the_legacy_text_of_each_missing_reply_is_unchanged() {
        assert_eq!(
            NoReply::Timeout(Duration::from_secs(60)).legacy("researcher"),
            "the durable agent \"researcher\" gave no answer: no reply arrived within 60s"
        );
        assert_eq!(
            NoReply::Rejected("no".into()).legacy("researcher"),
            "the durable agent \"researcher\" gave no answer: no"
        );
        assert_eq!(
            NoReply::Interrupted.legacy("researcher"),
            "the durable agent \"researcher\" gave no answer: \
             a person interrupted this op while it waited for the reply"
        );
    }

    /// A state-memory refusal keeps the text of before issue #3012. The
    /// text reaches the input of the next model turn, so a strict replay
    /// of an older history compares it.
    #[test]
    fn a_refused_state_memory_edit_records_the_text_of_before() {
        let labels = BTreeSet::new();
        let mut full = MemoryBlock::new("memory", "notes", 4);
        full.entries.push("tea".to_owned());
        let cases = [
            (
                json!({"action": "replace", "block": "memory", "old": "milk", "text": "x"}),
                "[Tool] no entry in \"memory\" contains \"milk\"",
            ),
            (
                json!({"action": "add", "block": "nope", "text": "x"}),
                "[Tool] no memory block \"nope\"; the blocks are [\"memory\"]",
            ),
        ];
        for (arguments, text) in cases {
            let call = ToolCall {
                id: "c1".to_owned(),
                name: "memory".to_owned(),
                arguments,
            };
            let mut blocks = vec![full.clone()];
            let outcome = state_memory_edit(&mut blocks, &call, &labels);
            assert_eq!(outcome, ToolOutcome::error(text), "{text}");
        }
    }
}
