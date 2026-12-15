//! The activity bodies: model calls, tool calls, and the always-on hooks.
//!
//! [`AgentHarness`] holds the parts that do real work: the
//! [`AgentModel`], the [`Tool`]s, the [`ToolPolicy`], the memory store, the
//! delivery and the precheck. The engine runs its methods as activities, so
//! each result is recorded once and replayed after that.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::agent::AgentProfile;
use crate::agent::overlay_store::ProfileOverlayStore;
use crate::authorization::AUTHORIZATION_REQUIRED;
use crate::bounds::{exceeds_bytes, json_len};
use crate::consolidate_all::AgentDirectory;
use crate::delivery::{Delivery, LogDelivery, ParkedAuthorization, ParkedCall, Report};
use crate::episode::EpisodeStore;
use crate::error::{AgentError, ErrorKind};
use crate::flow::{FlowRules, Released, call_labels};
use crate::followup::FOLLOWUP_TOOL;
use crate::heartbeat::{HeartbeatTask, Precheck};
use crate::live::{Coalescer, LiveEvent, LiveSink};
use crate::mcp_import::{imported, live_entry_digest};
use crate::memory::{MEMORY_TOOL, MemoryScope, MemorySnapshot, MemoryStore, MemoryTool};
use crate::mesh::{DELEGATE_TOOL, Peer, delegate_definition, valid_name};
use crate::mesh_control::{MESH_BUDGET_EXCEEDED, MeshBudget, MeshBudgetExceeded, MeshSpend};
use crate::message::{ChatMessage, ContentPart, RunId, SessionId, TokenUsage, ToolDefinition};
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse, UNKNOWN_MODEL_ID};
use crate::policy::{
    AllowAll, RunInfo, Strictest, ToolDecision, ToolPolicy, ToolRules, effect_refusal,
};
use crate::refine::{DEFAULT_PROPOSER_TIMEOUT, OverlayProposer};
use crate::response_cache::{CacheKey, KeyTenant, ResponseCache};
use crate::reversibility::kernel::{self, CallPath, may_execute, refused_path};
use crate::reversibility::landing::reported_class;
use crate::reversibility::outcome::{self, classified, trusted_read};
use crate::reversibility::{
    Against, BASE_VOCAB, BeforeImage, CAPTURE_FAILED, CAPTURE_LATE_EXPIRY, CAPTURE_REFUSED,
    CAPTURE_TOO_LARGE, CallClass, CaptureRequest, Captured, CeilingRefused, Checked, Dropped,
    EFFECT_NOT_OPTED_IN, ENTRY_DIGEST_ON_PLAIN_CALL, Executed, Fence, IrreversibleEffect,
    Modifiers, OUTCOME_UNKNOWN, OutcomeKind, Precondition, ReconcileRequest, Reconciled,
    RemoteCopy, Residue, RevMode, RevTurn, UndoIntent, UndoToken, Violation, Waiver, WaiverRefused,
    call_request_refusal, capture_limit, check_capture, check_ceiling, check_reconciled,
    check_waiver, clamp_token, confined, copy_in_time, echo_holds, effect_request_refusal,
    entry_digest_refusal, fence_capture, live_key, recheck, recorded_class, recorded_class_in,
    routes_to_effect, token_copy, waived, with_run_rules, with_table,
};
use crate::sampling::{
    AnswerKeyFn, PolicyRead, PolicyStoreError, SamplingPolicy, SamplingPolicyStore, SweepItem,
    SweepItemStore, SweepPage,
};
use crate::score::Scorer;
use crate::skill::{LOAD_SKILL_TOOL, SkillTool};
use crate::store_scope::StoreScope;
use crate::tool::{Tool, ToolContext, ToolEffect};
use autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
use autumn_harvest::failure::{ActivityFailure, IntoActivityErrorString};
use autumn_harvest::time::Timestamp;

use crate::transcript::{
    InMemoryTranscriptStore, PREFIX_MISSING, TranscriptStore, WindowOwner, chain,
};
use crate::types::{ModelTurn, ModelTurnRequest, SkillLookup, ToolCallRequest, ToolOutcome};
use crate::workspace::{WorkspaceHandle, WorkspaceMount, WorkspaceRef, WorkspaceStore};

/// The default cap on one tool result and on one delegation answer, in
/// characters. [`AgentHarness::tool_output_limit`] changes it.
pub const DEFAULT_TOOL_OUTPUT_LIMIT: usize = 8_000;

/// The name of the model that [`AgentHarness::new`] takes (issue #2271).
///
/// A task, a peer or a profile with no model name uses it. A mandate
/// allowlist names it as any other model.
pub const DEFAULT_MODEL: &str = "default";

/// The default and highest time budget of one score: 13 minutes (issue
/// #2441).
///
/// It stays below the 15-minute `start_to_close` of `agent_score`. A slow
/// scorer therefore ends as a failure that the harness reports. SQLite
/// reports an engine timeout only after the body returns.
pub const DEFAULT_SCORE_TIMEOUT: Duration = Duration::from_mins(13);

/// The default time budget of one model call: 13 minutes.
///
/// With [`DEFAULT_POLICY_TIMEOUT`], three [`DEFAULT_CACHE_TIMEOUT`] budgets
/// and one [`DEFAULT_BUDGET_TIMEOUT`], it stays below the 15-minute `start_to_close` of
/// `agent_model_turn`. A slow call therefore ends as a
/// retryable failure that the harness reports. It does not end as an engine
/// timeout, which SQLite reports only after the body returns.
pub const DEFAULT_MODEL_TIMEOUT: Duration = Duration::from_mins(13);

/// The default time budget of one tool call: 9 minutes.
///
/// It is below the 10-minute `start_to_close` of `agent_tool_call`. A slow
/// tool therefore gives the model an error result, and the run goes on.
/// The deadline of the attempt also bounds the call, less
/// [`SAVE_RESERVE`]. A slow tool that is not confined is an unknown outcome
/// (issue #3018).
pub const DEFAULT_TOOL_TIMEOUT: Duration = Duration::from_mins(9);

/// The time that a tool call keeps before the deadline of its attempt for
/// the workspace save: one minute (issue #3018).
///
/// The open and the execute of a call end at the deadline less this
/// reserve. A timeout of the harness therefore fires before
/// `start_to_close`, which would fail the run. The save then uses the
/// reserve. A deadline shorter than four reserves keeps a quarter of the
/// time left instead, so the tool still gets most of it.
pub const SAVE_RESERVE: Duration = Duration::from_mins(1);

/// The note that leads the result of a call whose workspace save failed
/// (issue #3019, P2).
///
/// The tool ran and returned its output, but the store did not keep its
/// file changes. The head does not move, so the next call reads the
/// workspace as before this call. Only a tool that is not confined gets the
/// note. A confined call runs again instead.
pub const NOT_SAVED_NOTE: &str = "[workspace] The file changes of this call were not saved; the workspace is as before the call.";

/// The most time that a timed-out tool gets to stop after its cancellation
/// fires: 10 seconds (issue #3018).
///
/// The grace is also at most a quarter of the budget of the call, so it
/// always ends inside [`SAVE_RESERVE`]. The harness drops the call after
/// it.
pub(crate) const CANCEL_GRACE: Duration = Duration::from_secs(10);

/// The time that a tool call keeps after its save to report its result
/// before the deadline: 5 seconds (issue #3018).
pub(crate) const REPORT_RESERVE: Duration = Duration::from_secs(5);

/// The time that a reconcile leaves before the deadline of its attempt
/// (issue #3023). It is the cancel grace and the report reserve, because
/// [`bounded`] can use the full grace after the budget ends.
const RECONCILE_RESERVE: Duration = CANCEL_GRACE.saturating_add(REPORT_RESERVE);

/// The default time budget of the policy for all tool calls of one turn: one
/// minute.
///
/// A policy can wait on I/O. Without a budget, a stalled policy would hang
/// the model turn, and SQLite cannot end the turn from outside.
pub const DEFAULT_POLICY_TIMEOUT: Duration = Duration::from_secs(60);

/// The default time budget of one memory read, delivery, approval notice or
/// precheck: 30 seconds.
///
/// It is below the one-minute `start_to_close` of the shortest of those
/// activities. SQLite cannot end a stalled call from outside.
pub const DEFAULT_HOOK_TIMEOUT: Duration = Duration::from_secs(30);

/// The LLM budget gate of a turn that has no run budget to check.
pub(crate) fn no_gate() -> std::future::Ready<Result<(), String>> {
    std::future::ready(Ok(()))
}

/// The default time budget of one response-cache call: 5 seconds.
///
/// One turn makes at most three cache calls: the tenant read, the lookup and
/// the store. Each call has this budget. A cache call over it is a miss.
pub const DEFAULT_CACHE_TIMEOUT: Duration = Duration::from_secs(5);

/// The default time budget of the LLM budget check of one turn: 10 seconds
/// (issue #1997).
///
/// The check reads the spend of the run and of its tenant before the model
/// call. Without a budget, a slow pool or a slow read could use up the
/// `start_to_close` of the turn.
pub const DEFAULT_BUDGET_TIMEOUT: Duration = Duration::from_secs(10);

/// The bytes that the `ToolOutcome` JSON adds around its content.
const OUTCOME_ENVELOPE_BYTES: u64 = 64;

/// The mark at the end of a cut result.
pub(crate) const TRUNCATED: &str = "…[truncated]";

/// The model, the tools, and the policy behind the two agent activities.
///
/// Install it once per worker. On a `HarvestBuilder`, pass it to
/// [`register`](crate::register). Under `HarvestPlugin`, pass it to
/// `HarvestPlugin::agent`. On a `SqliteRuntime`, pass it to
/// `sqlite::register`.
#[derive(Debug, Clone)]
pub struct AgentHarness {
    client: Arc<dyn AgentModel>,
    models: BTreeMap<String, Arc<dyn AgentModel>>,
    tools: Vec<Arc<dyn Tool>>,
    policy: Arc<dyn ToolPolicy>,
    temperature: Option<f32>,
    tool_output_limit: usize,
    max_result_bytes: u64,
    model_timeout: Duration,
    tool_timeout: Duration,
    policy_timeout: Duration,
    hook_timeout: Duration,
    cache_timeout: Duration,
    budget_timeout: Duration,
    memory: Option<Arc<dyn MemoryStore>>,
    episodes: Option<Arc<dyn EpisodeStore>>,
    directory: Option<Arc<dyn AgentDirectory>>,
    delivery: Arc<dyn Delivery>,
    precheck: Option<Arc<dyn Precheck>>,
    cache: Option<ResponseCache>,
    roster: Vec<Peer>,
    flow: FlowRules,
    profiles: Vec<AgentProfile>,
    transcripts: Arc<dyn TranscriptStore>,
    mesh_budgets: Vec<MeshBudget>,
    mesh_spend: Option<Arc<dyn MeshSpend>>,
    live: Option<Arc<dyn LiveSink>>,
    workspace: Option<WorkspaceStore>,
    proposer: Option<Arc<dyn OverlayProposer>>,
    proposer_timeout: Duration,
    refine_sources: Option<Arc<dyn crate::refine::RefineSources>>,
    /// The finder of the forward call of a compensation (issue #3038).
    /// [`AgentHarness::undo_source`] installs the sealed reader of issue
    /// #3046 here. With none, each compensation gives `undo_source_missing`.
    undo_source: Option<Arc<dyn crate::reversibility::FindForward>>,
    /// The undo window of the tokens and the remote copies of this worker
    /// (issues #3033 and #3047). It counts from the call.
    undo_window: Duration,
    #[cfg(feature = "eval")]
    composer: Option<Arc<dyn crate::refine::OverlayComposer>>,
    #[cfg(feature = "eval")]
    selector: Option<Arc<dyn crate::refine::OverlaySelector>>,
    sampling: Option<Arc<dyn SamplingPolicyStore>>,
    sweep_items: Option<SweepItemStore>,
    scorers: BTreeMap<String, Arc<dyn Scorer>>,
    answer_keys: BTreeMap<String, Arc<dyn AnswerKeyFn>>,
    score_timeout: Duration,
    overlays: Option<Arc<dyn ProfileOverlayStore>>,
    /// The highest reversibility mode that a run of this worker may use
    /// (issue #2997). It is `Off` unless the app raises it.
    reversibility_ceiling: RevMode,
    /// The re-run guard of a tool call is off (issue #3020). It is `false`
    /// unless the app sets it.
    rerun_in_doubt: bool,
    /// The app-level operator waivers (issue #3001). A task waiver counts
    /// only when this list or a registered profile holds an equal one.
    waivers: Vec<Waiver>,
}

impl AgentHarness {
    /// A harness with no tools and the [`AllowAll`] policy.
    #[must_use]
    pub fn new(client: Arc<dyn AgentModel>) -> Self {
        Self {
            client,
            models: BTreeMap::new(),
            transcripts: Arc::new(InMemoryTranscriptStore::default()),
            mesh_budgets: Vec::new(),
            mesh_spend: None,
            live: None,
            workspace: None,
            proposer: None,
            proposer_timeout: DEFAULT_PROPOSER_TIMEOUT,
            refine_sources: None,
            undo_source: None,
            undo_window: crate::reversibility::DEFAULT_UNDO_WINDOW,
            #[cfg(feature = "eval")]
            composer: None,
            #[cfg(feature = "eval")]
            selector: None,
            sampling: None,
            sweep_items: None,
            scorers: BTreeMap::new(),
            answer_keys: BTreeMap::new(),
            score_timeout: DEFAULT_SCORE_TIMEOUT,
            overlays: None,
            reversibility_ceiling: RevMode::Off,
            rerun_in_doubt: false,
            waivers: Vec::new(),
            tools: Vec::new(),
            policy: Arc::new(AllowAll),
            temperature: None,
            tool_output_limit: DEFAULT_TOOL_OUTPUT_LIMIT,
            max_result_bytes: DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
            model_timeout: DEFAULT_MODEL_TIMEOUT,
            tool_timeout: DEFAULT_TOOL_TIMEOUT,
            policy_timeout: DEFAULT_POLICY_TIMEOUT,
            hook_timeout: DEFAULT_HOOK_TIMEOUT,
            cache_timeout: DEFAULT_CACHE_TIMEOUT,
            budget_timeout: DEFAULT_BUDGET_TIMEOUT,
            memory: None,
            episodes: None,
            directory: None,
            delivery: Arc::new(LogDelivery),
            precheck: None,
            cache: None,
            roster: Vec::new(),
            flow: FlowRules::new(),
            profiles: Vec::new(),
        }
    }

    /// Set the reversibility ceiling of the worker (issue #2997).
    ///
    /// A run that opts in takes the lower rank of its opt-in and the
    /// ceiling, at run start and at each durable op start. The default is
    /// `Off`. Raise it only after the workers of the previous release
    /// drain, because an opted-in run then records a new patch marker.
    ///
    /// The ceiling allows `Off`, `Shadow` and `Enforce` (issue #3031).
    /// Under `Enforce` a class with a basis other than `HarnessVerified`
    /// still reads `Irreversible`, because the clamp stays until phase 3.
    /// Turn `Enforce` on only from shadow data.
    ///
    /// # Errors
    ///
    /// Refuses `Unknown` always, because it is a mode of a newer release.
    pub fn reversibility_ceiling(mut self, mode: RevMode) -> Result<Self, CeilingRefused> {
        self.reversibility_ceiling = check_ceiling(mode)?;
        Ok(self)
    }

    /// Run a tool call again after a re-dispatch, even when its earlier
    /// start may have acted (issue #3020).
    ///
    /// A crash, a reclaim, a lease giveback or a redrive can start a tool
    /// call again. By default the harness then runs only a call whose
    /// repeat is safe: a confined tool, a trusted read or an idempotent
    /// tool. Any other call ends as an unknown outcome with the cause
    /// `Rerun`, and the model reads [`OUTCOME_UNKNOWN`].
    ///
    /// Set `true` only for an app that relies on at-least-once tool runs.
    /// The guard then stays off in every mode, and a write can run twice.
    #[must_use]
    pub const fn rerun_in_doubt(mut self, rerun: bool) -> Self {
        self.rerun_in_doubt = rerun;
        self
    }

    /// The reversibility ceiling of the worker. It is never `Unknown`.
    pub(crate) const fn rev_ceiling(&self) -> RevMode {
        self.reversibility_ceiling
    }

    /// Add one app-level operator waiver (issue #3001).
    ///
    /// `agent_loop` and `agent_heartbeat` are generic starts, so any client
    /// can put a waiver in a task. The model-turn activity honours a task
    /// waiver only when the harness holds an equal one, from this list or
    /// from a profile of [`agent`](Self::agent).
    ///
    /// # Errors
    ///
    /// Refuses a waiver with no source and a waiver of a kind that this
    /// binary does not know, because neither can lower a cell.
    pub fn waiver(mut self, waiver: Waiver) -> Result<Self, WaiverRefused> {
        check_waiver(&waiver)?;
        self.waivers.push(waiver);
        Ok(self)
    }

    /// Whether the operator gave this harness `waiver`, in the app-level
    /// list or in a registered profile.
    fn holds_waiver(&self, waiver: &Waiver) -> bool {
        self.waivers.contains(waiver)
            || self
                .profiles
                .iter()
                .any(|profile| profile.waivers.contains(waiver))
    }

    /// The waivers of `rev` that this harness holds. See
    /// [`waiver`](Self::waiver).
    fn held_waivers(&self, rev: &RevTurn) -> Vec<Waiver> {
        rev.waivers
            .iter()
            .filter(|waiver| self.holds_waiver(waiver))
            .cloned()
            .collect()
    }

    /// Add one tool.
    ///
    /// The harness never shows a tool named [`LOAD_SKILL_TOOL`], and logs a
    /// warning for it. It also logs each finding of the reversibility lint
    /// ([`lint_tool`](crate::reversibility::lint_tool), issue #2992). The
    /// lint changes no behaviour.
    #[must_use]
    pub fn tool(mut self, tool: Arc<dyn Tool>) -> Self {
        warn_reserved(tool.as_ref());
        crate::reversibility::log_lint(tool.as_ref());
        self.tools.push(tool);
        self
    }

    /// Add several tools.
    #[must_use]
    pub fn tools(mut self, tools: impl IntoIterator<Item = Arc<dyn Tool>>) -> Self {
        for tool in tools {
            self = self.tool(tool);
        }
        self
    }

    /// Set the policy that decides on each tool call.
    #[must_use]
    pub fn policy(mut self, policy: Arc<dyn ToolPolicy>) -> Self {
        self.policy = policy;
        self
    }

    /// Set the sampling temperature of every model call.
    #[must_use]
    pub const fn temperature(mut self, temperature: f32) -> Self {
        self.temperature = Some(temperature);
        self
    }

    /// Set the cap on one tool result and on one delegation answer, in
    /// characters.
    ///
    /// [`Peer::answer_limit`] overrides it for one peer. The delegation
    /// result marks a cut answer with `"truncated": true` (issue #2481). A
    /// byte share of the request cap also cuts a delegation answer.
    #[must_use]
    pub const fn tool_output_limit(mut self, limit: usize) -> Self {
        self.tool_output_limit = limit;
        self
    }

    /// Set the activity-result cap of the workers, in bytes. Set it when the
    /// workers use a cap other than the engine default.
    ///
    /// A larger tool result is cut to fit. A model reply that does not fit
    /// ends the run as `reply_too_large`. A cap of zero is no cap, as in the
    /// engine. A cap under 256 bytes cannot hold the `oversized` turn, so the
    /// activity can still fail.
    ///
    /// A worker with a payload store offloads a large result, and the engine
    /// skips its cap for it. The harness cannot see the store, so set zero for
    /// such a worker.
    #[must_use]
    pub const fn max_result_bytes(mut self, bytes: u64) -> Self {
        self.max_result_bytes = bytes;
        self
    }

    /// The activity-result cap of the workers, in bytes.
    pub(crate) const fn result_cap(&self) -> u64 {
        self.max_result_bytes
    }

    /// Set the overlay proposer of the refine stages (issue #2379).
    #[must_use]
    pub fn proposer(mut self, proposer: Arc<dyn OverlayProposer>) -> Self {
        self.proposer = Some(proposer);
        self
    }

    /// Read the source runs of a refine run from `sources` (issue #2380).
    #[must_use]
    pub fn refine_sources(mut self, sources: Arc<dyn crate::refine::RefineSources>) -> Self {
        self.refine_sources = Some(sources);
        self
    }

    /// Read the source of each undo token through `source` (issue #3046).
    ///
    /// The `agent_tool_compensate` activity reads the recorded forward call
    /// of a token through it. Without one, each compensation gives
    /// `undo_source_missing`, and the token stays open. Pass a
    /// `postgres::Sources` or a `sqlite::Sources`. The slot is apart from
    /// [`refine_sources`](Self::refine_sources), so one install never
    /// grants the other.
    #[must_use]
    pub fn undo_source(mut self, source: Arc<dyn crate::reversibility::UndoSource>) -> Self {
        self.undo_source = Some(Arc::new(crate::reversibility::InstalledSource(source)));
        self
    }

    /// Set the undo window of this worker (issues #3033 and #3047).
    ///
    /// The window counts from the call. A token keeps the lower of its own
    /// bound and the clock of its effect plus the window. A `Remote`
    /// before-image must expire inside the window of its capture. The
    /// default is [`DEFAULT_UNDO_WINDOW`](crate::reversibility::DEFAULT_UNDO_WINDOW).
    ///
    /// A value above [`MAX_UNDO_WINDOW`](crate::reversibility::MAX_UNDO_WINDOW)
    /// is cut to it, with a warning at startup. Zero turns off every token
    /// and every remote copy outside the workspace. The class clamp stays.
    ///
    /// Keep the history retention of the source workflow type, of
    /// `agent_compensation` and of each tenant override at the window or
    /// longer. A source that retention deleted gives `Expired`.
    #[must_use]
    pub fn undo_window(mut self, window: Duration) -> Self {
        let max = crate::reversibility::MAX_UNDO_WINDOW;
        if window > max {
            tracing::warn!(
                asked = ?window,
                cap = ?max,
                "the undo window is above its cap; the harness cuts it to the cap"
            );
        }
        self.undo_window = window.min(max);
        self
    }

    /// The source reader of a refine run, if one is installed.
    #[cfg(feature = "eval")]
    pub(crate) fn sources(&self) -> Option<&Arc<dyn crate::refine::RefineSources>> {
        self.refine_sources.as_ref()
    }

    /// Set the overlay composer of a refine run (issue #2380).
    #[cfg(feature = "eval")]
    #[must_use]
    pub fn composer(mut self, composer: Arc<dyn crate::refine::OverlayComposer>) -> Self {
        self.composer = Some(composer);
        self
    }

    #[cfg(feature = "eval")]
    pub(crate) fn overlay_composer(&self) -> Option<&Arc<dyn crate::refine::OverlayComposer>> {
        self.composer.as_ref()
    }

    /// Set the selector of a refine run (issue #2380). With none, the run
    /// picks by the probe results and asks no model.
    #[cfg(feature = "eval")]
    #[must_use]
    pub fn selector(mut self, selector: Arc<dyn crate::refine::OverlaySelector>) -> Self {
        self.selector = Some(selector);
        self
    }

    #[cfg(feature = "eval")]
    pub(crate) fn overlay_selector(&self) -> Option<&Arc<dyn crate::refine::OverlaySelector>> {
        self.selector.as_ref()
    }

    /// Set the time budget of one proposer call.
    ///
    /// The budget is at most [`DEFAULT_PROPOSER_TIMEOUT`], so every stage
    /// fits in the `start_to_close` of `agent_refine_propose`. A higher
    /// value or zero sets the default.
    #[must_use]
    pub fn proposer_timeout(mut self, timeout: Duration) -> Self {
        self.proposer_timeout = if timeout.is_zero() {
            DEFAULT_PROPOSER_TIMEOUT
        } else {
            timeout.min(DEFAULT_PROPOSER_TIMEOUT)
        };
        self
    }

    /// Set the store of the sampling policies (issue #2439).
    ///
    /// Without a store, each strategy run reads every default, so it is
    /// refused.
    #[must_use]
    pub fn sampling_policies(mut self, store: Arc<dyn SamplingPolicyStore>) -> Self {
        self.sampling = Some(store);
        self
    }

    /// Set the store of sweep item lists.
    ///
    /// A sweep whose input holds a stored reference reads its items here.
    /// Without a store, such a sweep fails before its first model call.
    #[must_use]
    pub fn sweep_items(mut self, store: SweepItemStore) -> Self {
        self.sweep_items = Some(store);
        self
    }

    /// One page of a stored sweep list, for the `agent_sweep_items`
    /// activity.
    ///
    /// # Errors
    ///
    /// Returns a non-retryable error when the harness has no item store, or
    /// the list does not match its reference. Returns a retryable error
    /// when the store fails or takes longer than the hook timeout.
    pub async fn sweep_page(&self, page: &SweepPage) -> Result<Vec<SweepItem>, String> {
        let Some(store) = &self.sweep_items else {
            return Err(ActivityFailure::non_retryable(
                "Config",
                "the harness has no sweep item store; add it with AgentHarness::sweep_items",
            )
            .into_error_payload());
        };
        match tokio::time::timeout(self.hook_timeout, store.page(&page.items, page.start)).await {
            Ok(Ok(items)) => Ok(items),
            Ok(Err(err)) => Err(model_failure(&err)),
            Err(_) => Err(model_failure(&AgentError::new(
                ErrorKind::Unavailable,
                "the sweep item store did not answer within the hook timeout",
            ))),
        }
    }

    /// The sampling policy of `kind`, for the `agent_sampling_policy`
    /// activity.
    ///
    /// A harness with no store reads every default.
    ///
    /// # Errors
    ///
    /// Returns a non-retryable error for a kind that is not valid or a
    /// stored policy that does not decode. Returns a retryable error when
    /// the store fails. The model reads neither.
    pub async fn sampling_policy(&self, kind: &str) -> Result<PolicyRead, String> {
        let Some(store) = &self.sampling else {
            return Ok(PolicyRead {
                policy: SamplingPolicy::default(),
                revision: 0,
            });
        };
        match tokio::time::timeout(self.hook_timeout, store.read(kind)).await {
            Ok(Ok(read)) => Ok(read),
            Ok(Err(
                err @ (PolicyStoreError::InvalidKind { .. } | PolicyStoreError::Corrupt { .. }),
            )) => Err(
                ActivityFailure::non_retryable("SamplingPolicyInvalid", err.to_string())
                    .into_error_payload(),
            ),
            Ok(Err(err)) => Err(err.to_string()),
            Err(_) => Err(format!(
                "the sampling policy store did not answer within {:?}",
                self.hook_timeout
            )),
        }
    }

    /// Read the active overlay of each kind from `store` (issue #2372).
    #[must_use]
    pub fn overlay_store(mut self, store: Arc<dyn ProfileOverlayStore>) -> Self {
        self.overlays = Some(store);
        self
    }

    pub(crate) fn overlays(&self) -> Option<&Arc<dyn ProfileOverlayStore>> {
        self.overlays.as_ref()
    }

    pub(crate) fn overlay_proposer(&self) -> Option<&Arc<dyn OverlayProposer>> {
        self.proposer.as_ref()
    }

    /// The time budget of one proposer call.
    pub(crate) const fn proposer_budget(&self) -> Duration {
        self.proposer_timeout
    }

    /// Add a scorer under its id (issue #2441). The `agent_score` activity
    /// calls it.
    ///
    /// A later scorer with the same id replaces the earlier one.
    #[must_use]
    pub fn scorer(mut self, scorer: Arc<dyn Scorer>) -> Self {
        self.scorers.insert(scorer.id().to_owned(), scorer);
        self
    }

    /// Whether the harness has a scorer with this id.
    #[must_use]
    pub fn has_scorer(&self, id: &str) -> bool {
        self.scorers.contains_key(id)
    }

    pub(crate) fn scorer_of(&self, id: &str) -> Option<&Arc<dyn Scorer>> {
        self.scorers.get(id)
    }

    /// Add an app key function of the vote strategy under its id. The
    /// `agent_vote_key` activity calls it.
    ///
    /// A later function with the same id replaces the earlier one. A vote
    /// can name only an id that is an agent name, so the harness logs a
    /// warning for any other id.
    #[must_use]
    pub fn answer_key(mut self, key: Arc<dyn AnswerKeyFn>) -> Self {
        if !crate::mesh::valid_name(key.id()) {
            tracing::warn!(
                id = %truncate(key.id(), crate::mesh::MAX_NAME_LEN),
                "an answer key id that is not an agent name: no vote can name it"
            );
        }
        self.answer_keys.insert(key.id().to_owned(), key);
        self
    }

    /// Whether the harness has an app key function with this id.
    #[must_use]
    pub fn has_answer_key(&self, id: &str) -> bool {
        self.answer_keys.contains_key(id)
    }

    pub(crate) fn answer_key_of(&self, id: &str) -> Option<&Arc<dyn AnswerKeyFn>> {
        self.answer_keys.get(id)
    }

    /// Set the time budget of one score, judge calls included.
    ///
    /// The budget is at most [`DEFAULT_SCORE_TIMEOUT`], so a score fits in
    /// the `start_to_close` of `agent_score`. A higher value or zero sets
    /// the default.
    #[must_use]
    pub fn score_timeout(mut self, timeout: Duration) -> Self {
        self.score_timeout = if timeout.is_zero() {
            DEFAULT_SCORE_TIMEOUT
        } else {
            timeout.min(DEFAULT_SCORE_TIMEOUT)
        };
        self
    }

    /// The time budget of one score.
    pub(crate) const fn score_budget(&self) -> Duration {
        self.score_timeout
    }

    /// The time budget of one model call.
    pub(crate) const fn model_budget(&self) -> Duration {
        self.model_timeout
    }

    /// Set the time budget of one model call.
    #[must_use]
    pub const fn model_timeout(mut self, timeout: Duration) -> Self {
        self.model_timeout = timeout;
        self
    }

    /// Set the time budget of one tool call.
    ///
    /// The open of the workspace, the execute and the save each get it. The
    /// deadline of the attempt, less [`SAVE_RESERVE`], can end the open and
    /// the execute sooner (issue #3018).
    #[must_use]
    pub const fn tool_timeout(mut self, timeout: Duration) -> Self {
        self.tool_timeout = timeout;
        self
    }

    /// Set the time budget of the policy for all tool calls of one turn. A
    /// call that has no decision when the budget ends is denied.
    #[must_use]
    pub const fn policy_timeout(mut self, timeout: Duration) -> Self {
        self.policy_timeout = timeout;
        self
    }

    /// Set the time budget of one memory read, delivery, approval notice or
    /// precheck.
    #[must_use]
    pub const fn hook_timeout(mut self, timeout: Duration) -> Self {
        self.hook_timeout = timeout;
        self
    }

    /// Set the memory store. A run with a memory scope reads a snapshot from
    /// it and gets the `memory` tool.
    #[must_use]
    pub fn memory(mut self, store: Arc<dyn MemoryStore>) -> Self {
        self.memory = Some(store);
        self
    }

    /// Set the episode store (issue #2454). A kind with
    /// [`AgentProfile::episodes`] keeps its episode log in it.
    #[must_use]
    pub fn episodes(mut self, store: Arc<dyn EpisodeStore>) -> Self {
        self.episodes = Some(store);
        self
    }

    /// Set the agent directory (issue #2540). The dispatcher
    /// `agent_consolidate_all` lists the agents of each scheduled kind with
    /// it.
    #[must_use]
    pub fn directory(mut self, directory: Arc<dyn AgentDirectory>) -> Self {
        self.directory = Some(directory);
        self
    }

    /// The agent directory, or a non-retryable error that names the fix.
    pub(crate) fn agent_directory(&self) -> Result<&Arc<dyn AgentDirectory>, String> {
        self.directory
            .as_ref()
            .ok_or_else(crate::consolidate_all::directory_missing)
    }

    /// The time budget of one store or hook call.
    pub(crate) const fn hook_limit(&self) -> Duration {
        self.hook_timeout
    }

    /// The memory store, or a non-retryable error that names the fix.
    pub(crate) fn memory_store(&self) -> Result<&Arc<dyn MemoryStore>, String> {
        self.memory.as_ref().ok_or_else(|| {
            ActivityFailure::non_retryable(
                "MemoryStoreMissing",
                "the agent writes facts, but no memory store is installed: call AgentHarness::memory",
            )
            .into_error_payload()
        })
    }

    /// The episode store, or a non-retryable error that names the fix.
    pub(crate) fn episode_store(&self) -> Result<&Arc<dyn EpisodeStore>, String> {
        self.episodes.as_ref().ok_or_else(|| {
            ActivityFailure::non_retryable(
                "EpisodeStoreMissing",
                "the kind keeps episodes, but no episode store is installed: call AgentHarness::episodes",
            )
            .into_error_payload()
        })
    }

    /// Run one store call of `what` under the hook timeout. A timeout is a
    /// retryable failure. The store result comes back as it is.
    pub(crate) async fn hooked_agent<T>(
        &self,
        what: &str,
        call: impl std::future::Future<Output = Result<T, AgentError>>,
    ) -> Result<Result<T, AgentError>, String> {
        tokio::time::timeout(self.hook_timeout, call)
            .await
            .map_err(|_| self.hook_timed_out("StoreTimeout", what))
    }

    /// Run one store call of `what` under the hook timeout, as an activity
    /// error payload.
    pub(crate) async fn hooked<T>(
        &self,
        what: &str,
        call: impl std::future::Future<Output = Result<T, AgentError>>,
    ) -> Result<T, String> {
        self.hooked_agent(what, call)
            .await?
            .map_err(|err| model_failure(&err))
    }

    /// Set where reports go. The default is [`LogDelivery`].
    #[must_use]
    pub fn delivery(mut self, delivery: Arc<dyn Delivery>) -> Self {
        self.delivery = delivery;
        self
    }

    /// Set the cheap check that can skip a heartbeat before any model call.
    #[must_use]
    pub fn precheck(mut self, precheck: Arc<dyn Precheck>) -> Self {
        self.precheck = Some(precheck);
        self
    }

    /// Serve an identical model call from `cache`, across runs.
    ///
    /// The model must name itself through [`AgentModel::model_id`]. A model
    /// with no id is never cached.
    #[must_use]
    pub fn response_cache(mut self, cache: ResponseCache) -> Self {
        if self.client.model_id().is_none() {
            tracing::warn!("the model has no model_id, so the response cache serves nothing");
        }
        self.cache = Some(cache);
        self
    }

    /// Add the model `name` to the registry (issue #2271).
    ///
    /// A task, a peer, a profile or a heartbeat names it. The model-turn
    /// input records the name, so replay asks the same model. The name
    /// [`DEFAULT_MODEL`] replaces the model of [`AgentHarness::new`].
    #[must_use]
    pub fn model_named(mut self, name: impl Into<String>, model: Arc<dyn AgentModel>) -> Self {
        let name = name.into();
        if name == DEFAULT_MODEL {
            self.client = model;
        } else {
            self.models.insert(name, model);
        }
        self
    }

    /// Whether the registry holds the model `name`. It always holds
    /// [`DEFAULT_MODEL`].
    #[must_use]
    pub fn has_model(&self, name: &str) -> bool {
        name == DEFAULT_MODEL || self.models.contains_key(name)
    }

    /// Whether the harness holds the app tool `name` (issue #2373).
    ///
    /// A built-in tool is not an app tool. Neither is an app tool with the
    /// name of a built-in, because a built-in can take its place in a run.
    #[must_use]
    pub fn has_tool(&self, name: &str) -> bool {
        !is_builtin_name(name) && self.tools.iter().any(|tool| tool.name() == name)
    }

    /// The name of each named model route of the registry.
    #[cfg_attr(not(feature = "eval"), allow(dead_code))]
    pub(crate) fn model_names(&self) -> impl Iterator<Item = &str> {
        self.models.keys().map(String::as_str)
    }

    /// The model `name`. `None` is the [`DEFAULT_MODEL`].
    ///
    /// # Errors
    ///
    /// Returns a non-retryable activity error payload when the registry has
    /// no such model. A retry cannot add it.
    pub(crate) fn model(&self, name: Option<&str>) -> Result<&Arc<dyn AgentModel>, String> {
        match name {
            None | Some(DEFAULT_MODEL) => Ok(&self.client),
            Some(name) => self.models.get(name).ok_or_else(|| {
                ActivityFailure::non_retryable(
                    "UnknownModel",
                    format!(
                        "the harness has no model named {:?}; add it with AgentHarness::model_named",
                        truncate(name, crate::mesh::MAX_NAME_LEN)
                    ),
                )
                .into_error_payload()
            }),
        }
    }

    /// Keep the workspaces of durable agents in `store` (issue #2274). A
    /// profile turns a workspace on with `AgentProfile::workspace`.
    #[must_use]
    pub fn workspace(mut self, store: WorkspaceStore) -> Self {
        self.workspace = Some(store);
        self
    }

    /// Send the live text of every model turn to `sink`, on every backend
    /// (issue #2268). Pass a model that implements
    /// [`AgentModel::chat_stream`] to get text while the model writes.
    #[must_use]
    pub fn live_sink(mut self, sink: Arc<dyn LiveSink>) -> Self {
        self.live = Some(sink);
        self
    }

    /// Cap the spend of a mesh in each period (issue #2272). A spent budget
    /// refuses the model turns of the mesh. Set the spend source with
    /// [`mesh_spend`](Self::mesh_spend).
    #[must_use]
    pub fn mesh_budget(mut self, budget: MeshBudget) -> Self {
        self.mesh_budgets.push(budget);
        self
    }

    /// Read the spend of a mesh from `source`, such as the cost ledger.
    #[must_use]
    pub fn mesh_spend(mut self, source: Arc<dyn MeshSpend>) -> Self {
        self.mesh_spend = Some(source);
        self
    }

    /// Refuse a turn of `mesh` when a budget of the mesh is spent.
    ///
    /// # Errors
    ///
    /// Returns a non-retryable [`MESH_BUDGET_EXCEEDED`] payload with the
    /// period end. A budget with no spend source fails closed as a config
    /// error. A failed read is retryable.
    pub(crate) async fn check_mesh_budget(
        &self,
        mesh: Option<&str>,
        now: Timestamp,
    ) -> Result<(), String> {
        let Some(mesh) = mesh else {
            return Ok(());
        };
        let budgets = self
            .mesh_budgets
            .iter()
            .filter(|budget| budget.mesh == mesh);
        for budget in budgets {
            let Some(source) = &self.mesh_spend else {
                return Err(ActivityFailure::non_retryable(
                    "MeshSpendMissing",
                    "a mesh budget needs a spend source: call AgentHarness::mesh_spend",
                )
                .into_error_payload());
            };
            let (since, until) = budget.period.window(now);
            let spend = tokio::time::timeout(self.budget_timeout, source.spent(mesh, since))
                .await
                .map_err(|_| "the read took longer than the budget timeout".to_owned())
                .and_then(|read| read.map_err(|err| err.to_string()))
                .map_err(|reason| {
                    autumn_harvest::llm_budget::check_failed(&reason).into_error_payload()
                })?;
            if budget.is_spent(&spend) {
                let details = MeshBudgetExceeded {
                    mesh: mesh.to_owned(),
                    until_ms: until.as_millisecond(),
                };
                return Err(ActivityFailure::non_retryable(
                    MESH_BUDGET_EXCEEDED,
                    format!("the mesh {mesh:?} has spent its budget for this period"),
                )
                .with_details(serde_json::to_value(details).unwrap_or_default())
                .into_error_payload());
            }
        }
        Ok(())
    }

    /// Keep the windows of model turns in `store`, so a later turn records
    /// only the messages it adds (issue #2264). The default is an
    /// [`InMemoryTranscriptStore`]. A shared store lets a delta hit on every
    /// worker.
    #[must_use]
    pub fn transcript_store(mut self, store: Arc<dyn TranscriptStore>) -> Self {
        self.transcripts = store;
        self
    }

    /// Put each key of the memory, episode, transcript, workspace and
    /// response cache stores in the namespace that `scope` names.
    ///
    /// An app that runs this harness on a Harvest per tenant calls it, so
    /// two tenants with one agent id never share data. Call it after each
    /// store is set. A store set later is not scoped.
    ///
    /// A [`CacheScope::Shared`](crate::CacheScope::Shared) response cache
    /// keeps one namespace, as its scope asks. The other stores of the
    /// harness hold data of a kind or of the app, so they keep their keys.
    #[must_use]
    pub fn scope_stores(mut self, scope: Arc<dyn StoreScope>) -> Self {
        use crate::store_scope::{
            ScopedBlobs, ScopedEpisodes, ScopedIndex, ScopedMemory, ScopedTranscripts,
        };
        self.memory = self.memory.map(|inner| -> Arc<dyn MemoryStore> {
            Arc::new(ScopedMemory {
                inner,
                scope: Arc::clone(&scope),
            })
        });
        self.episodes = self.episodes.map(|inner| -> Arc<dyn EpisodeStore> {
            Arc::new(ScopedEpisodes {
                inner,
                scope: Arc::clone(&scope),
            })
        });
        self.transcripts = Arc::new(ScopedTranscripts {
            inner: self.transcripts,
            scope: Arc::clone(&scope),
        });
        self.workspace = self.workspace.map(|store| {
            store.map_blobs(|inner| {
                Arc::new(ScopedBlobs {
                    inner,
                    scope: Arc::clone(&scope),
                })
            })
        });
        self.cache = self
            .cache
            .map(|cache| cache.map_index(|inner| Arc::new(ScopedIndex { inner, scope })));
        self
    }

    /// The whole window of `request`: its prefix from the transcript store,
    /// then its messages. A turn with `remember` keeps the window in the
    /// store.
    ///
    /// # Errors
    ///
    /// Returns a non-retryable [`PREFIX_MISSING`] payload when the store does
    /// not hold the prefix. The workflow then sends the full form.
    async fn window(&self, request: &mut ModelTurnRequest) -> Result<Vec<ChatMessage>, String> {
        let added = std::mem::take(&mut request.messages);
        // A chain digest of the prefix and the added messages equals the
        // digest of the whole window, so one hash pass is enough.
        // The digest reads the added messages before the window takes them.
        let (digest, window) = match &request.prefix {
            None => (request.remember.then(|| chain(None, &added)), added),
            Some(prefix) => {
                // The digest check makes a changed window a miss, so a
                // shared store cannot put words into a turn.
                // A store that hangs is a miss, as a store error is.
                let held =
                    tokio::time::timeout(self.hook_timeout, self.transcripts.get(&prefix.digest))
                        .await
                        .ok()
                        .flatten()
                        .filter(|held| u32::try_from(held.len()).is_ok_and(|len| len == prefix.len))
                        .filter(|held| chain(None, held) == prefix.digest)
                        .ok_or_else(|| {
                            ActivityFailure::non_retryable(
                                PREFIX_MISSING,
                                "the transcript store does not hold the prefix of this turn",
                            )
                            .into_error_payload()
                        })?;
                let digest = request
                    .remember
                    .then(|| chain(Some(&prefix.digest), &added));
                let mut window = held;
                window.extend(added);
                (digest, window)
            }
        };
        if let Some(digest) = digest {
            let owner = WindowOwner::new(&request.run_id, request.session_id.as_ref());
            if tokio::time::timeout(
                self.hook_timeout,
                self.transcripts.put(owner, &digest, &window),
            )
            .await
            .is_err()
            {
                tracing::warn!("the transcript store did not keep a window in time");
            }
        }
        Ok(window)
    }

    /// The windows that `session` keeps in the transcript store. `None`
    /// means that the store cannot count.
    ///
    /// # Errors
    ///
    /// Returns the store error, or a timeout.
    pub async fn transcript_count(&self, session: SessionId) -> Result<Option<u64>, String> {
        self.hooked("the transcript store", self.transcripts.count(&session))
            .await
    }

    /// Delete every window that `session` keeps in the transcript store,
    /// and count them. `None` means that the store cannot erase by session.
    ///
    /// # Errors
    ///
    /// Returns the store error, or a timeout.
    pub async fn transcript_erase(&self, session: SessionId) -> Result<Option<u64>, String> {
        self.hooked("the transcript store", self.transcripts.erase(&session))
            .await
    }

    /// Add one peer to the roster. A run whose mandate names the peer can
    /// delegate to it. When two peers share a name, the later one wins at
    /// lookup.
    #[must_use]
    pub fn peer(mut self, peer: Peer) -> Self {
        self.roster.push(peer);
        self
    }

    /// Add the profile of one kind of durable agent. When two profiles share
    /// a kind, the later one wins.
    #[must_use]
    pub fn agent(mut self, profile: AgentProfile) -> Self {
        self.profiles.push(profile);
        self
    }

    /// The profile of the agent kind `kind`, if the harness has one.
    #[must_use]
    pub fn agent_profile(&self, kind: &str) -> Option<AgentProfile> {
        self.profiles
            .iter()
            .rev()
            .find(|profile| profile.kind == kind)
            .cloned()
    }

    /// Every profile, in the order of [`agent`](Self::agent).
    pub(crate) fn agent_profiles(&self) -> &[AgentProfile] {
        &self.profiles
    }

    /// Install flow rules. They gate each tool call against the labels that
    /// the run tree has exercised.
    #[must_use]
    pub fn flow_rules(mut self, rules: FlowRules) -> Self {
        self.flow = rules;
        self
    }

    /// The peers of the roster that `names` lists, in name order.
    ///
    /// The result skips a name with no peer and a peer with an invalid name.
    #[must_use]
    pub fn discover_peers(&self, names: &[String]) -> Vec<Peer> {
        let wanted: BTreeSet<&String> = names.iter().collect();
        let mut found = BTreeMap::new();
        for peer in self
            .roster
            .iter()
            .filter(|peer| wanted.contains(&peer.name))
        {
            if valid_name(&peer.name) {
                // History records the resolved limit, so replay cuts each
                // answer as the live run did (issue #2481).
                let mut peer = peer.clone();
                peer.answer_limit.get_or_insert(self.tool_output_limit);
                found.insert(peer.name.clone(), peer);
            } else {
                tracing::warn!(peer = %peer.name, "a peer with an invalid name is left out");
            }
        }
        found.into_values().collect()
    }

    /// Set the time budget of one response-cache call. One turn makes at
    /// most three. Keep the sum of the model, policy, cache and budget-check
    /// budgets below the 15-minute `start_to_close` of `agent_model_turn`.
    #[must_use]
    pub const fn cache_timeout(mut self, timeout: Duration) -> Self {
        self.cache_timeout = timeout;
        self
    }

    /// Set the time budget of the LLM budget check of one turn (issue
    /// #1997). Keep the sum of the model, policy, cache and budget-check
    /// budgets below the 15-minute `start_to_close` of `agent_model_turn`.
    #[must_use]
    pub const fn budget_timeout(mut self, timeout: Duration) -> Self {
        self.budget_timeout = timeout;
        self
    }

    /// Run the LLM budget check of one turn (issue #1997).
    ///
    /// A refusal returns the refusal. A check over the budget time fails as
    /// a retryable `LlmBudgetCheckFailed`. Either way, the turn calls no
    /// model, so a retry pays nothing.
    pub(crate) async fn check_budget<F>(&self, check: impl FnOnce() -> F) -> Result<(), String>
    where
        F: std::future::Future<Output = Result<(), String>>,
    {
        let budget = self.budget_timeout;
        let Ok(checked) = tokio::time::timeout(budget, check()).await else {
            let reason = format!("the read took longer than {budget:?}");
            return Err(autumn_harvest::llm_budget::check_failed(&reason).into_error_payload());
        };
        checked
    }

    /// Whether a turn can use the response cache: the harness has a cache,
    /// and a model has an id.
    pub(crate) fn cache_active(&self) -> bool {
        self.cache.is_some()
            && std::iter::once(&self.client)
                .chain(self.models.values())
                .any(|model| model.model_id().is_some())
    }

    /// The time budget of one response-cache call, the tenant read included.
    pub(crate) const fn cache_budget(&self) -> Duration {
        self.cache_timeout
    }

    /// Run one model call, then ask the policy about each tool call.
    ///
    /// The decisions are part of the result. Replay reads them back, so a
    /// policy that reads changing state cannot change a recorded run.
    ///
    /// With a response cache, `request.tenant` scopes the key. This method
    /// does not read the verified tenant of the run. The `agent_model_turn`
    /// activity does, so register [`activities`](crate::activities) on
    /// Postgres. A hit skips the model call. The policy still decides each
    /// tool call.
    ///
    /// A turn that exceeds the result cap does not fail. The method cuts each
    /// decision reason. When the turn still does not fit, the method returns a
    /// turn with [`ModelTurn::oversized`] set.
    ///
    /// # Errors
    ///
    /// Returns an activity error payload. A failure that a retry can fix is
    /// retryable: a rate limit, a transport fault, a provider outage, or the
    /// time budget. Every other failure is not.
    pub async fn model_turn(&self, request: ModelTurnRequest) -> Result<ModelTurn, String> {
        let tenant = CacheTenant::declared(request.tenant.as_deref());
        self.model_turn_in(request, tenant, |_content| {}).await
    }

    /// Run one model call, let `prepare` edit the model content, then ask
    /// the policy about each tool call.
    ///
    /// The evaluation harness uses `prepare` to set the recorded call ids
    /// before the policy reads them. It skips the response cache, because an
    /// evaluation measures the live answer of the candidate.
    ///
    /// # Errors
    ///
    /// The errors of [`model_turn`](Self::model_turn).
    #[cfg(feature = "eval")]
    pub(crate) async fn model_turn_with(
        &self,
        request: ModelTurnRequest,
        prepare: impl FnMut(&mut Vec<ContentPart>),
    ) -> Result<ModelTurn, String> {
        self.model_turn_in(request, CacheTenant::Skip, prepare)
            .await
    }

    /// [`model_turn_with`](Self::model_turn_with), with the tenant that
    /// scopes the response cache.
    pub(crate) async fn model_turn_in(
        &self,
        request: ModelTurnRequest,
        tenant: CacheTenant,
        prepare: impl FnMut(&mut Vec<ContentPart>),
    ) -> Result<ModelTurn, String> {
        self.model_turn_timed_in(request, tenant, prepare, None, Timestamp::now(), no_gate)
            .await
            .map(|(turn, _latency)| turn)
    }

    /// [`model_turn_in`](Self::model_turn_in), with the latency of the model
    /// call (issue #1996).
    ///
    /// The latency covers the model call only, not the cache or the policy.
    /// It is `None` when a cache hit answers the turn, because no model call
    /// ran.
    ///
    /// `publish` gets the live events of a turn whose request sets `stream`
    /// (issue #2268). The live sink of the harness gets them for every turn.
    ///
    /// `now` is the clock of the runtime. The mesh budget window uses it, so
    /// it agrees with the clock of the ledger rows (issue #2272).
    ///
    /// `gate` is the LLM budget check of the caller (issue #1997). It runs
    /// with the mesh budget check, only before a live model call (issue
    /// #2913). A cache hit calls no model and costs nothing, so a spent cap
    /// still lets it through.
    pub(crate) async fn model_turn_timed_in<G>(
        &self,
        request: ModelTurnRequest,
        tenant: CacheTenant,
        prepare: impl FnMut(&mut Vec<ContentPart>),
        publish: Option<&(dyn Fn(&LiveEvent) + Send + Sync)>,
        now: Timestamp,
        gate: impl FnOnce() -> G,
    ) -> Result<(ModelTurn, Option<Duration>), String>
    where
        G: std::future::Future<Output = Result<(), String>>,
    {
        let span = tracing::info_span!(
            "agent_model_turn",
            gen_ai.agent.name = tracing::field::Empty
        );
        if let Some(agent) = &request.agent {
            span.record("gen_ai.agent.name", agent.as_str());
        }
        self.model_turn_spanned(request, tenant, prepare, publish, now, gate)
            .instrument(span)
            .await
    }

    /// The tools of one turn: the built-in tools that the decision checks,
    /// and the definitions that the model sees.
    fn turn_tools(&self, request: &ModelTurnRequest) -> (Vec<Arc<dyn Tool>>, Vec<ToolDefinition>) {
        let mut builtins = self.builtins(
            request.memory_scope.as_ref(),
            request.extra_tools.iter().cloned(),
        );
        if request.skills {
            builtins.push(Arc::new(SkillTool));
        }
        // Only a run with a mandate names its acting agent.
        let mandate = request.agent.is_some();
        // Under a mandate with no peer to offer, a `delegate` call is still a
        // delegation. A hidden stand-in lets the decision treat it as the
        // workflow tool, so the workflow refuses it with a named verdict.
        let hidden_delegate = mandate && !builtins.iter().any(|tool| tool.name() == DELEGATE_TOOL);
        if hidden_delegate {
            builtins.push(Arc::new(WorkflowTool(delegate_definition(&[], None))));
        }
        let tools = self
            .permitted(&builtins, request.allowed_tools.as_ref())
            .filter(|tool| !(hidden_delegate && tool.name() == DELEGATE_TOOL))
            .map(|tool| guided(tool, &builtins, &request.tool_guidance))
            .collect();
        (builtins, tools)
    }

    /// The body of [`model_turn_timed_in`](Self::model_turn_timed_in).
    async fn model_turn_spanned<G>(
        &self,
        request: ModelTurnRequest,
        tenant: CacheTenant,
        mut prepare: impl FnMut(&mut Vec<ContentPart>),
        publish: Option<&(dyn Fn(&LiveEvent) + Send + Sync)>,
        now: Timestamp,
        gate: impl FnOnce() -> G,
    ) -> Result<(ModelTurn, Option<Duration>), String>
    where
        G: std::future::Future<Output = Result<(), String>>,
    {
        let live = Live {
            run_id: request.run_id.clone(),
            step: request.steps_used,
            publish: publish.filter(|_| request.stream),
            sink: self.live.as_deref(),
        };
        let client = self.model(request.model.as_deref())?;
        // The budget checks run before the first live model call only.
        let mut gate = Some(gate);
        let mut request = request;
        let messages = self.window(&mut request).await?;
        let (builtins, tools) = self.turn_tools(&request);
        let allowed = request.allowed_tools.as_ref();
        let chat = ChatRequest {
            messages,
            tools,
            max_tokens: request.max_output_tokens,
            temperature: self.temperature,
            draw: request.draw,
        };
        // The key holds the model id, so one model never reads the answer
        // of another.
        let key = self.cache_key(client.as_ref(), &tenant, &chat);
        let mut cached = match &key {
            Some(key) => self.cache_lookup(key).await,
            None => None,
        };
        // At most two passes. A hit whose turn is over the result cap is a
        // miss, so the second pass asks the model. Both passes share one
        // policy budget, so the turn stays inside `start_to_close`.
        let mut policy_budget = self.policy_timeout;
        let mut latency = None;
        loop {
            let cache_hit = cached.is_some();
            // A fresh answer waits for its decisions before it reaches the cache.
            let mut fresh = None;
            let response = if let Some(response) = cached.take() {
                // No model call ran, so the turn spent no tokens.
                ChatResponse {
                    usage: TokenUsage::default(),
                    ..response
                }
            } else {
                // A spent cap refuses the turn here, before any model call.
                // The cache answered nothing, so a retry pays nothing.
                if let Some(gate) = gate.take() {
                    gate().await?;
                    self.check_mesh_budget(request.mesh.as_deref(), now).await?;
                }
                let (response, elapsed) = self.live_call(client.as_ref(), &chat, &live).await?;
                latency = Some(elapsed);
                fresh = key.as_ref().map(|key| (key, response.clone()));
                response
            };
            let mut content = response.content;
            prepare(&mut content);
            // A hit calls no model, so it costs nothing.
            let cost_usd_micros = (!cache_hit)
                .then(|| priced(client.as_ref(), &response.usage))
                .flatten();
            let mut turn = ModelTurn {
                cache_hit,
                cost_usd_micros,
                ..ModelTurn::reply(content, response.stop_reason, response.usage)
            };
            let info = RunInfo {
                run_id: RunId::new(request.run_id.clone()),
                session_id: request.session_id.clone(),
                steps_used: request.steps_used,
                max_steps: request.max_steps,
                usage: request.usage.saturating_add(response.usage),
                unattended: request.unattended,
            };
            self.decide_calls(
                &mut turn,
                &info,
                Scope {
                    read_only: request.read_only,
                    builtins: &builtins,
                    allowed,
                    exercised: &request.flow_labels,
                    released: &request.flow_released,
                    allowed_effects: request.allowed_effects.as_ref(),
                    rev: request.rev.as_ref(),
                    now,
                },
                &mut policy_budget,
            )
            .await;
            if request.interruptible {
                turn.interruptible = self.interruptible_calls(&turn, &builtins);
            }
            // Only a run where phase 3 acts lists its captures,
            // so any other turn keeps its bytes (issue #3036).
            // The undo intents of issue #3037 follow the same rule.
            if request.rev.as_ref().is_some_and(|rev| rev.compensation) {
                turn.captures = self.capturing_calls(&turn, &builtins);
                turn.compensates = self.listed_calls(&turn, &builtins, Tool::compensates);
            }
            // The cache serves and keeps only an answer whose whole turn fits.
            // The check uses the turn before the cut below. A cached turn that
            // exceeds the cap would end every identical run as
            // `reply_too_large`.
            let fits = self.fits_result_cap(&turn);
            if cache_hit && !fits {
                tracing::warn!("a cached answer does not fit the result cap; calling the model");
                continue;
            }
            if let Some((key, response)) = fresh
                && fits
            {
                self.cache_store(key, &response).await;
            }
            return Ok((fit_turn(turn, self.max_result_bytes), latency));
        }
    }

    /// Record one model call in the agent cost ledger (issue #1996).
    ///
    /// A ledger refusal does not fail the turn, because the reply is already
    /// paid for. [`ledger_call`](Self::ledger_call) builds the call.
    pub(crate) fn record_turn(
        &self,
        ctx: &autumn_harvest::context::ActivityContext,
        model: Option<&str>,
        usage: &TokenUsage,
        latency: Duration,
    ) {
        if let Err(err) = ctx.record_llm_call(self.ledger_call(model, usage, latency)) {
            tracing::warn!(error = %err, "the agent cost ledger refused a model turn");
        }
    }

    /// The cost ledger call of one model turn (issues #1996 and #2275).
    ///
    /// Both backends record this call: Postgres through the activity
    /// context, SQLite through its ledger closure. So one script gives the
    /// same rows on both. The call keeps its tokens even when the model
    /// metadata is bad:
    /// - no model id, or one that the ledger refuses, becomes
    ///   [`UNKNOWN_MODEL_ID`];
    /// - a cost that the ledger refuses is dropped, so the call is unpriced.
    ///
    /// Each refusal logs a warning.
    pub(crate) fn ledger_call(
        &self,
        model: Option<&str>,
        usage: &TokenUsage,
        latency: Duration,
    ) -> autumn_harvest::llm_ledger::LlmCall {
        use autumn_harvest::llm_ledger::LlmCall;

        // A turn on an unknown model fails before its call, so the default
        // is never priced for it.
        let client = self.model(model).unwrap_or(&self.client);
        let mut model = client.model_id().unwrap_or(UNKNOWN_MODEL_ID);
        if let Err(err) = LlmCall::new(model, 0, 0).validate() {
            tracing::warn!(
                error = %err,
                "the agent cost ledger refused the model id; recording the turn as {UNKNOWN_MODEL_ID:?}"
            );
            model = UNKNOWN_MODEL_ID;
        }
        let cost = priced(client.as_ref(), usage);
        let mut call = LlmCall::new(
            model,
            u64::from(usage.input_tokens),
            u64::from(usage.output_tokens),
        )
        .with_latency(latency);
        if let Some(cost) = cost {
            call = call.with_cost_usd_micros(cost);
        }
        call
    }

    /// Ask the policy about each tool call of `turn`, in order.
    ///
    /// A request that carries `rev` also records the class of each call in
    /// `turn.classes`, and adds the reversibility table as the last layer
    /// (issue #2999). Under `Shadow` the layer changes no decision. A run
    /// where phase 3 acts also records the entry digest of each imported
    /// call in `turn.entry_digests` (issue #3061).
    ///
    /// One deadline bounds the whole decision phase. A per-call budget would
    /// let many stalled calls add up past `start_to_close`. The phase spends
    /// from `budget` and leaves the rest in it for a second pass. A stalled
    /// policy denies the call. That fails closed, and the model reads why.
    async fn decide_calls(
        &self,
        turn: &mut ModelTurn,
        info: &RunInfo,
        scope: Scope<'_>,
        budget: &mut Duration,
    ) {
        let Scope {
            read_only,
            builtins,
            allowed,
            exercised,
            released,
            allowed_effects,
            rev,
            now,
        } = scope;
        // The waivers that the operator gave this harness. A task waiver
        // that no operator gave lowers nothing (issue #3001).
        let held = rev.map(|rev| self.held_waivers(rev)).unwrap_or_default();
        let started = tokio::time::Instant::now();
        let deadline = started + *budget;
        // The effect rules and the read-only rules go first. Their deny ends
        // the decision, so the app policy is not asked about a call that
        // cannot run.
        let mut layers: Vec<Arc<dyn ToolPolicy>> = Vec::new();
        if let Some(effects) = allowed_effects {
            layers.push(Arc::new(ToolRules::only_effects(effects)));
        }
        if read_only {
            layers.push(Arc::new(ToolRules::read_only()));
        }
        let layered: Arc<dyn ToolPolicy>;
        let policy: &dyn ToolPolicy = if layers.is_empty() {
            self.policy.as_ref()
        } else {
            layers.push(Arc::clone(&self.policy));
            layered = Arc::new(Strictest::new(layers));
            layered.as_ref()
        };
        // Each call that is not denied may run. Its labels count for the
        // calls after it in this turn before it runs, so the check fails
        // closed. A release counts only after the approval, so a call that
        // waits releases nothing for the calls after it.
        let mut seen = exercised.clone();
        let can_release = self.flow.can_release();
        for (index, call) in turn.calls().into_iter().enumerate() {
            if can_release {
                turn.releases.push(Released::new());
            }
            // Each call records its class, a denied call included, so the
            // list stays parallel to the decisions.
            let class = rev.map(|rev| {
                let tool = self.visible(builtins).find(|tool| tool.name() == call.name);
                let class = recorded_class_in(tool, rev.vocab, self.lifts(rev.compensation));
                turn.classes.push(class.clone());
                // A run where phase 3 acts records the entry digest of an
                // imported call with its class (issue #3061). The workflow
                // copies it into the request, so a replay never reads the
                // live manifest. Any other turn keeps its bytes.
                if rev.compensation
                    && let (Some(digest), Ok(at)) =
                        (tool.and_then(live_entry_digest), u32::try_from(index))
                {
                    turn.entry_digests.insert(at, digest.to_owned());
                }
                // The key that a waiver must name. An unknown tool has none
                // (issue #3058).
                let key = tool.and_then(live_key);
                (rev, class, tool.is_some_and(stand_in), key)
            });
            if !permits(builtins, allowed, &call.name) {
                turn.decisions.push(ToolDecision::Deny {
                    reason: format!("the tool {:?} is not in this agent's mandate", call.name),
                });
                if !self.flow.is_empty() {
                    turn.labels.push(BTreeSet::new());
                }
                continue;
            }
            let tool = self.visible(builtins).find(|tool| tool.name() == call.name);
            if tool.is_none() && !self.flow.is_empty() {
                // This worker cannot label the call. Another worker with
                // another tool list could run it with no labels.
                turn.decisions.push(ToolDecision::Deny {
                    reason: format!("unknown tool {:?}: flow rules need its labels", call.name),
                });
                turn.labels.push(BTreeSet::new());
                continue;
            }
            let decide = policy.decide(&call, tool, info);
            let mut decision = tokio::time::timeout_at(deadline, decide)
                .await
                .unwrap_or_else(|_| ToolDecision::Deny {
                    reason: format!("the policy did not decide within {:?}", self.policy_timeout),
                });
            if !self.flow.is_empty() {
                let labels = call_labels(tool);
                let (flow, freed) = self.flow.decide(&seen, released, &labels);
                decision = strictest(decision, flow);
                if !matches!(decision, ToolDecision::Deny { .. }) {
                    seen.extend(labels.iter().cloned());
                    if let Some(slot) = turn.releases.last_mut() {
                        *slot = freed;
                    }
                }
                turn.labels.push(labels);
            }
            // The workflow gates a tool that it runs itself by its own
            // class, so the table skips its stand-in.
            if let Some((rev, class, false, key)) = &class {
                let table = Table {
                    rev,
                    waivers: &held,
                    now,
                };
                decision = table.layer(turn, key.as_deref(), class, decision);
            }
            turn.decisions.push(decision);
        }
        *budget = budget.saturating_sub(started.elapsed());
    }

    /// For each tool call of `turn`, whether its tool opts in to an
    /// interrupt (issue #2265). An unknown tool does not.
    fn interruptible_calls(&self, turn: &ModelTurn, builtins: &[Arc<dyn Tool>]) -> Vec<bool> {
        turn.calls()
            .iter()
            .map(|call| {
                self.visible(builtins)
                    .find(|tool| tool.name() == call.name)
                    .is_some_and(Tool::interruptible)
            })
            .collect()
    }

    /// The indexes of the calls of `turn` whose tool captures its target
    /// before it runs (issue #3036). An unknown tool does not capture.
    ///
    /// A workspace tool is never listed. Its before-image is the pre-call
    /// head that the request carries, so it needs no capture activity.
    fn capturing_calls(&self, turn: &ModelTurn, builtins: &[Arc<dyn Tool>]) -> Vec<u32> {
        self.listed_calls(turn, builtins, |tool| {
            tool.captures() && !tool.uses_workspace()
        })
    }

    /// The indexes of the calls of `turn` whose visible tool passes `pick`.
    /// An unknown tool is never listed.
    fn listed_calls(
        &self,
        turn: &ModelTurn,
        builtins: &[Arc<dyn Tool>],
        pick: impl Fn(&dyn Tool) -> bool,
    ) -> Vec<u32> {
        let mut indexes = Vec::new();
        for (index, call) in turn.calls().iter().enumerate() {
            let listed = self
                .visible(builtins)
                .find(|tool| tool.name() == call.name)
                .is_some_and(&pick);
            if let (true, Ok(index)) = (listed, u32::try_from(index)) {
                indexes.push(index);
            }
        }
        indexes
    }

    /// Send `chat` to `client` within the model time budget, and send each
    /// piece of answer text to `live` while the model writes (issue #2268).
    /// One live model call, streamed when the turn streams, with its latency.
    async fn live_call(
        &self,
        client: &dyn AgentModel,
        chat: &ChatRequest,
        live: &Live<'_>,
    ) -> Result<(ChatResponse, Duration), String> {
        let started = std::time::Instant::now();
        let response = if live.is_on() {
            self.stream_model(client, chat, live).await?
        } else {
            self.call_model(client, chat).await?
        };
        Ok((response, started.elapsed()))
    }

    async fn stream_model(
        &self,
        client: &dyn AgentModel,
        chat: &ChatRequest,
        live: &Live<'_>,
    ) -> Result<ChatResponse, String> {
        live.send(&LiveEvent::Start {
            run_id: live.run_id.clone(),
            step: live.step,
        });
        let joined = std::sync::Mutex::new(Coalescer::new());
        let on_delta = |text: &str| {
            let ready = joined
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(text);
            if let Some(text) = ready {
                live.delta(text);
            }
        };
        let result =
            tokio::time::timeout(self.model_timeout, client.chat_stream(chat, &on_delta)).await;
        let rest = joined
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .flush();
        if let Some(text) = rest {
            live.delta(text);
        }
        result
            .map_err(|_| {
                ActivityFailure::retryable(
                    "ModelTimeout",
                    format!("the model did not answer within {:?}", self.model_timeout),
                )
                .into_error_payload()
            })?
            .map_err(|err| model_failure(&err))
    }

    /// Send `chat` to `client` within the model time budget.
    async fn call_model(
        &self,
        client: &dyn AgentModel,
        chat: &ChatRequest,
    ) -> Result<ChatResponse, String> {
        tokio::time::timeout(self.model_timeout, client.chat(chat))
            .await
            .map_err(|_| {
                ActivityFailure::retryable(
                    "ModelTimeout",
                    format!("the model did not answer within {:?}", self.model_timeout),
                )
                .into_error_payload()
            })?
            .map_err(|err| model_failure(&err))
    }

    /// The cache key of `chat`, or `None` when this turn skips the cache.
    ///
    /// The turn skips the cache when the harness has no cache, the model has
    /// no id, or the tenant says to skip.
    fn cache_key(
        &self,
        client: &dyn AgentModel,
        tenant: &CacheTenant,
        chat: &ChatRequest,
    ) -> Option<CacheKey> {
        let cache = self.cache.as_ref()?;
        let model_id = client.model_id()?;
        let tenant = match tenant {
            CacheTenant::None => KeyTenant::None,
            CacheTenant::Verified(name) => KeyTenant::Verified(name),
            CacheTenant::Declared(name) => KeyTenant::Declared(name),
            CacheTenant::Skip => return None,
        };
        cache
            .key(tenant, model_id, chat)
            .inspect_err(|err| tracing::warn!(error = %err, "the response cache skips this turn"))
            .ok()
    }

    /// The cached answer for `key`. A fault or a slow cache is a miss.
    async fn cache_lookup(&self, key: &CacheKey) -> Option<ChatResponse> {
        let cache = self.cache.as_ref()?;
        match tokio::time::timeout(self.cache_timeout, cache.lookup(key)).await {
            Ok(Ok(found)) => found,
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "response cache read failed; calling the model");
                None
            }
            Err(_) => {
                tracing::warn!(budget = ?self.cache_timeout, "response cache read timed out; calling the model");
                None
            }
        }
    }

    /// Whether a later hit on the answer of `turn` fits the result cap.
    ///
    /// The check measures the turn as a hit records it: the same content
    /// and decisions, no usage, and `cache_hit`. A zero cap is no cap, as on
    /// a worker.
    fn fits_result_cap(&self, turn: &ModelTurn) -> bool {
        let hit = ModelTurn {
            usage: TokenUsage::default(),
            cache_hit: true,
            ..turn.clone()
        };
        !exceeds_bytes(&hit, self.max_result_bytes)
    }

    /// Store a fresh answer. A fault or a slow cache is only a warning.
    async fn cache_store(&self, key: &CacheKey, response: &ChatResponse) {
        let Some(cache) = &self.cache else {
            return;
        };
        match tokio::time::timeout(self.cache_timeout, cache.store(key, response)).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::warn!(error = %err, "response cache write failed"),
            Err(_) => {
                tracing::warn!(budget = ?self.cache_timeout, "response cache write timed out");
            }
        }
    }

    /// Run one tool call.
    ///
    /// A tool failure, an unknown tool name, or a call over its time budget
    /// is a result the model reads, not an activity error. The run goes on.
    ///
    /// # Errors
    ///
    /// This method returns `Ok` for every tool outcome. The `Result` matches
    /// the activity signature.
    pub async fn tool_call(&self, request: ToolCallRequest) -> Result<ToolOutcome, String> {
        self.tool_call_with(request, CancellationToken::new(), None)
            .await
    }

    /// Run one tool call with the cancellation and the deadline of its
    /// activity attempt (issue #2913).
    ///
    /// The tool reads both in [`ToolContext::cancel`] and
    /// [`ToolContext::deadline`]. A tool that ignores them runs as under
    /// [`tool_call`](Self::tool_call).
    ///
    /// The open and the execute end at the deadline less [`SAVE_RESERVE`],
    /// and the save ends inside the deadline (issue #3018). At the end of
    /// its budget the call gets its own cancellation and a short grace, and
    /// is then dropped. The outcome of a timed-out call is `Unknown`, unless
    /// its tool is confined or a trusted read. The model then reads
    /// [`OUTCOME_UNKNOWN`], in every mode.
    ///
    /// It is the first start of the call. A backend that counts the earlier
    /// starts of the activity calls
    /// [`tool_call_with_starts`](Self::tool_call_with_starts) instead.
    ///
    /// # Errors
    ///
    /// The errors of [`tool_call`](Self::tool_call).
    pub async fn tool_call_with(
        &self,
        request: ToolCallRequest,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<ToolOutcome, String> {
        self.tool_call_with_starts(request, cancel, deadline, 0)
            .await
    }

    /// Run one tool call after `earlier_starts` earlier starts of its
    /// activity (issue #3020).
    ///
    /// `agent_tool_call` passes `ActivityContext::earlier_starts`. The tool
    /// reads `earlier_starts + 1` in [`ToolContext::attempt`].
    ///
    /// A re-run whose earlier start may have acted does not run. That is a
    /// call with an earlier start whose tool is not confined, not a trusted
    /// read and not idempotent. Its outcome is `Unknown` with the cause
    /// `Rerun`, in every mode, and the model reads [`OUTCOME_UNKNOWN`].
    /// A harness check that refuses a call with an earlier start gives the
    /// same outcome. Only a confined tool or a trusted read keeps basis 1.
    /// [`rerun_in_doubt`](Self::rerun_in_doubt) turns the guard off.
    ///
    /// A request with a precondition or an undo intent is refused before
    /// the tool runs. Only [`tool_effect_with_starts`](Self::tool_effect_with_starts)
    /// passes them to the tool (issue #3037).
    ///
    /// # Errors
    ///
    /// The errors of [`tool_call`](Self::tool_call).
    pub async fn tool_call_with_starts(
        &self,
        request: ToolCallRequest,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
        earlier_starts: u32,
    ) -> Result<ToolOutcome, String> {
        let started = Started {
            cancel,
            deadline,
            earlier_starts,
        };
        self.run_call(request, started, Route::Call).await
    }

    /// Run one guarded write after `earlier_starts` earlier starts of its
    /// activity (issue #3037).
    ///
    /// `agent_tool_effect` calls it for a request with a capture, a
    /// precondition, an undo intent or an entry digest. The call takes the path of
    /// [`tool_call_with_starts`](Self::tool_call_with_starts), with three
    /// changes:
    ///
    /// - The harness refuses some requests before the tool runs. It refuses
    ///   a request that does not opt in, an `Unknown` precondition and an
    ///   `Unknown` undo intent. It also refuses a precondition for a tool
    ///   that does not capture or that uses the workspace. It refuses an
    ///   entry digest of another shape, or for a tool that is not imported
    ///   (issue #3061). On a first start each refusal is `NoEffect`.
    /// - The tool runs [`Tool::execute_effect`] with
    ///   [`ToolContext::precondition`] and [`ToolContext::entry_digest`] set
    ///   from the request.
    /// - A result with a missing or different echo of the precondition
    ///   records [`Violation::PreconditionEcho`]. The outcome keeps its live
    ///   class and drops its undo token. A token stays only for a request
    ///   with an undo intent and a tool that compensates.
    ///
    /// # Errors
    ///
    /// The errors of [`tool_call`](Self::tool_call).
    pub async fn tool_effect_with_starts(
        &self,
        request: ToolCallRequest,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
        earlier_starts: u32,
    ) -> Result<ToolOutcome, String> {
        let started = Started {
            cancel,
            deadline,
            earlier_starts,
        };
        self.run_call(request, started, Route::Effect).await
    }

    /// The body of [`tool_call_with_starts`](Self::tool_call_with_starts)
    /// and [`tool_effect_with_starts`](Self::tool_effect_with_starts), on
    /// `route`.
    async fn run_call(
        &self,
        request: ToolCallRequest,
        started: Started,
        route: Route,
    ) -> Result<ToolOutcome, String> {
        let earlier_starts = started.earlier_starts;
        let mut builtins = self.builtins_labelled(
            request.memory_scope.as_ref(),
            std::iter::empty(),
            &request.flow_labels,
        );
        if request.skill.is_some() {
            builtins.push(Arc::new(SkillTool));
        }
        let name = &request.call.name;
        // Only an opted-in call or a fault path records a kind (M9, issues
        // #3017, #3018 and #3019). A request with no `rev` that meets no
        // fault then keeps the bytes of its outcome.
        let opted_in = request.rev.is_some();
        // A second check of the mandate. The decision and the call can run on
        // workers with different tool lists.
        if !permits(&builtins, request.allowed_tools.as_ref(), name) {
            let refusal =
                self.error_outcome(&format!("the tool {name:?} is not in this agent's mandate"));
            return Ok(self.unresolved(refusal, opted_in, name, earlier_starts));
        }
        let Some(tool) = self.visible(&builtins).find(|tool| tool.name() == name) else {
            let refusal = self.error_outcome(&format!("unknown tool {name:?}"));
            return Ok(self.unresolved(refusal, opted_in, name, earlier_starts));
        };
        // A stale imported pair reads as top. A `tools/list_changed` for
        // another tool must not raise the class of this call, so the pins
        // are checked again before the live class is read. Only a real diff
        // then demotes the pair.
        if opted_in {
            self.refresh_imported(tool, started.deadline, &started.cancel, SAVE_RESERVE)
                .await;
        }
        // An opted-in call records the live class on each outcome once the
        // tool resolves, a refusal and an error included (issue #3000). It
        // uses the clamps of the model-turn activity. Only a run where
        // phase 3 acts routes to the effect, so only that route reads the
        // lift (issue #3052).
        let live = request
            .rev
            .as_ref()
            .map(|rev| recorded_class_in(Some(tool), rev.vocab, self.lifts(route.effect())));
        // The effect route keeps the request, so the harness can delete a
        // remote copy that no recorded token names (issue #3047).
        let forward = route.effect().then(|| request.clone());
        let deadline = started.deadline;
        let ended = self
            .resolved_call(tool, live.as_ref(), request, started, route)
            .await?;
        let minted = ended.minted;
        let mut outcome = ended.outcome;
        // The timeout (P1, issue #3018), the failed save (P2, issue #3019)
        // and the refused re-run (P3, issue #3020) are fault paths. They
        // record their kind in every mode (M9).
        // A call with no opt-in reads the class of its tool for the trusted
        // bases, and records no class.
        let fault = ended.fault;
        let judged = live
            .clone()
            .or_else(|| fault.then(|| recorded_class(Some(tool), BASE_VOCAB)));
        if let Some(class) = judged.as_ref().filter(|_| opted_in || fault) {
            let (kind, unknown) = classified(
                ended.path,
                Some(class),
                ended.refusal_trusted,
                tool.reconciles(),
                ended.attempt,
            );
            let unknown_text = matches!(ended.path, CallPath::Timeout | CallPath::Rerun);
            if unknown_text && kind == OutcomeKind::Unknown {
                outcome.content = self.unknown_content(tool.name());
            }
            outcome.kind = Some(kind);
            outcome.unknown = unknown;
        }
        // A report of the tool raises the class before the cap, so a
        // dropped report still leaves its class (review fix of #3052).
        outcome.class = live.map(|class| reported_class(class, &outcome));
        fit_recorded(&mut outcome, self.max_result_bytes);
        if let Some((forward, minted)) = forward.zip(minted) {
            self.discard_unrecorded(&forward, minted, outcome.undo.as_deref(), deadline)
                .await;
        }
        Ok(outcome)
    }

    /// Delete the remote copy `minted` of a token of `forward`, unless the
    /// recorded token `kept` still names it (issue #3047).
    ///
    /// A dropped token records no copy, so erasure could not find it later.
    /// A failed delete only logs a warning. The target still deletes the
    /// copy at its expiry.
    async fn discard_unrecorded(
        &self,
        forward: &ToolCallRequest,
        minted: RemoteCopy,
        kept: Option<&UndoToken>,
        deadline: Option<tokio::time::Instant>,
    ) {
        if kept.and_then(token_copy).as_ref() == Some(&minted) {
            return;
        }
        for left in self.discard_copies(forward, &[minted], deadline).await {
            tracing::warn!(tool = %forward.call.name, reason = %left, "a dropped remote copy stays");
        }
    }

    /// Whether the call of `request` names a tool in its mandate that this
    /// harness knows, as the tool-call activity checks it.
    ///
    /// The write ledger records a tool name only when this holds. The model
    /// chooses the name, so an unknown name can hold personal data. Erasure
    /// never reaches a ledger row (record section 5.1, R29).
    pub(crate) fn resolves(&self, request: &ToolCallRequest) -> bool {
        let mut builtins = self.builtins_labelled(
            request.memory_scope.as_ref(),
            std::iter::empty(),
            &request.flow_labels,
        );
        if request.skill.is_some() {
            builtins.push(Arc::new(SkillTool));
        }
        let name = request.call.name.as_str();
        if !permits(&builtins, request.allowed_tools.as_ref(), name) {
            return false;
        }
        let mut found = false;
        for tool in self.visible(&builtins) {
            found |= tool.name() == name;
        }
        found
    }

    /// The outcome of a refusal of a call to `tool` before the tool
    /// resolves: the mandate or an unknown name. It records no class.
    ///
    /// On a first start an opted-in call records `NoEffect` by basis 1
    /// (issue #3017). After an earlier start no tool proves the repeat safe.
    /// That start may have acted, so the refusal is the fault path P3, in
    /// every mode.
    fn unresolved(
        &self,
        mut refusal: ToolOutcome,
        opted_in: bool,
        tool: &str,
        earlier_starts: u32,
    ) -> ToolOutcome {
        let path = refused_path(self.doubted(earlier_starts), false, false);
        if path == CallPath::Rerun {
            let (kind, unknown) =
                classified(path, None, false, false, earlier_starts.saturating_add(1));
            refusal = self.error_outcome(RERUN_REFUSAL);
            refusal.content = self.unknown_content(tool);
            refusal.kind = Some(kind);
            refusal.unknown = unknown;
        } else {
            refusal.kind = opted_in.then_some(OutcomeKind::NoEffect);
        }
        fit_recorded(&mut refusal, self.max_result_bytes);
        refusal
    }

    /// Check the pins of `tool` again when it is an imported pair that is
    /// stale.
    ///
    /// A stale pair reads as top until a listing checks it. The listing
    /// ends inside the stage budget of `deadline`, with `reserve` kept, and
    /// under a child of `cancel`. A failed listing leaves the pair stale, so
    /// it still reads as top and fails closed. A tool that is not an
    /// adapter, and a pair that is not stale, send nothing.
    pub(crate) async fn refresh_imported(
        &self,
        tool: &dyn Tool,
        deadline: Option<tokio::time::Instant>,
        cancel: &CancellationToken,
        reserve: Duration,
    ) {
        let Some(adapter) = crate::mcp_import::imported(tool) else {
            return;
        };
        if adapter.pinned_digest().is_none() || !adapter.is_stale() {
            return;
        }
        let budget = self.stage_budget(deadline, reserve);
        let bounds = crate::mcp_import::Bounds::new(
            Some(tokio::time::Instant::now() + budget),
            cancel.child_token(),
        );
        if let Err(err) = adapter.refresh(&bounds).await {
            tracing::warn!(
                tool = %tool.name(),
                error = %err,
                "the pins of an imported MCP tool could not be checked again",
            );
        }
    }

    /// The earlier starts that the re-run guard reads: 0 when
    /// [`rerun_in_doubt`](Self::rerun_in_doubt) turns the guard off.
    const fn doubted(&self, earlier_starts: u32) -> u32 {
        if self.rerun_in_doubt {
            0
        } else {
            earlier_starts
        }
    }

    /// Run one call whose tool resolved to `tool`. `live` is the live class
    /// of an opted-in call.
    ///
    /// The second checks of the decision run first. The reversibility
    /// re-check runs last among them (issue #3000). A refusal after an
    /// earlier start ends as a refused re-run, unless the harness holds each
    /// change of the tool. The re-run guard then runs before the open of the
    /// workspace (issue #3020). The result names the arm that ended the call,
    /// for its outcome kind (issue #3017).
    ///
    /// On [`Route::Effect`] the checks of the effect request run right after
    /// the second checks, and the tool runs [`Tool::execute_effect`] (issue
    /// #3037).
    async fn resolved_call(
        &self,
        tool: &dyn Tool,
        live: Option<&CallClass>,
        mut request: ToolCallRequest,
        started: Started,
        route: Route,
    ) -> Result<Ended, String> {
        let Started {
            cancel,
            deadline,
            earlier_starts,
        } = started;
        let attempt = earlier_starts.saturating_add(1);
        if let Some(refused) = self.refusal(tool, live, &request, route, earlier_starts) {
            return Ok(refused);
        }
        let call = request.call;
        // A built-in wins a name clash, so this is the skill tool.
        if let Some(lookup) = request.skill.filter(|_| tool.name() == LOAD_SKILL_TOOL) {
            return Ok(self.skill_outcome(lookup, &call.arguments));
        }
        // A re-dispatch runs the call again (P3, issue #3020). The earlier
        // start may have acted, so only a safe repeat runs. The guard runs
        // before the open, so a refused re-run loads no workspace.
        if !self.may_run_again(tool, live, earlier_starts) {
            return Ok(Ended::rerun(self.error_outcome(RERUN_REFUSAL), attempt));
        }
        // A read-only run can read the files but never moves the head. A call
        // that changes them there is an error (issue #2692). A probe never moves it either, because the head belongs to the
        // source scope (issue #2378).
        let keep_files = !request.read_only && request.probe_effects.is_none();
        // Only a tool that opts in loads the workspace (issue #2274).
        let mount = request.workspace.filter(|_| tool.uses_workspace());
        let handle = match &mount {
            Some(mount) => Some(self.open_workspace(mount, deadline).await?),
            None => None,
        };
        // The call ends before the save reserve of its attempt (issue
        // #3018). Its own token fires at that point. The token of the
        // activity still reaches it, as a parent.
        let budget = self.stage_budget(deadline, SAVE_RESERVE);
        let call_cancel = cancel.child_token();
        let (sent, intent, entry_digest) = route.guards(
            &mut request.precondition,
            request.undo_intent,
            &mut request.entry_digest,
        );
        let undo_deadline = self.effect_deadline(tool, request.rev.is_some(), route);
        let ctx = ToolContext {
            session_id: request.session_id,
            step: request.step,
            workspace: handle.clone(),
            cancel: call_cancel.clone(),
            deadline: deadline.map(|_| tokio::time::Instant::now() + budget),
            principal: request.principal,
            authorization_waits: request.authorization_waits,
            approval: request.approval,
            attempt,
            precondition: sent.clone(),
            undo_deadline,
            entry_digest,
            ..ToolContext::new(RunId::new(request.run_id), call.id)
        };
        let ended = bounded(
            route.invoke(tool, call.arguments, &ctx),
            budget,
            &call_cancel,
        )
        .await;
        let mut fault = false;
        let mut extras = None;
        // Only the `ToolRefused` path reads it (basis 4, issue #3060).
        let mut refusal_trusted = true;
        let (mut outcome, path) = match ended {
            Ok(Ok(executed)) if request.read_only && changed_workspace(handle.as_ref()) => {
                // A discarded call keeps no token, but its echo still counts.
                extras = Some(EffectExtras::of(executed).without_undo());
                // A read-only run never moves the head. A success result
                // would hide the dropped change from the model (issue #2692).
                // The tool returned a result, so this is the post-execute
                // discard.
                (
                    self.error_outcome(READ_ONLY_WORKSPACE_REFUSAL),
                    CallPath::Discarded,
                )
            }
            Ok(Ok(mut executed)) => {
                let output = std::mem::take(&mut executed.output);
                extras = Some(EffectExtras::of(executed));
                let saved = mount.as_ref().zip(handle.as_ref()).filter(|_| keep_files);
                let kept = self.kept(&output, saved, deadline, confined(tool)).await?;
                fault = kept.unsaved;
                (kept.outcome, kept.path)
            }
            Ok(Err(err)) if err.authorization().is_some() => {
                // A call that asks saves no workspace change (issue
                // #2954). Its next run starts from the same head.
                self.authorization_outcome(&err)
            }
            Ok(Err(err)) => {
                tracing::warn!(tool = %call.name, error = %err, "agent tool call failed");
                let failed = self.tool_failure(tool, live, &err, earlier_starts);
                (refusal_trusted, fault) = (failed.refusal_trusted, failed.fault);
                (failed.outcome, failed.path)
            }
            // A call whose kind is `Unknown` reads the text of an unknown
            // outcome instead (issue #3018).
            Err(TimedOut) => {
                fault = true;
                (
                    self.error_outcome(&format!("the tool did not finish within {budget:?}")),
                    CallPath::Timeout,
                )
            }
        };
        let minted = extras.filter(|_| route.effect()).and_then(|extras| {
            self.apply_extras(extras, &mut outcome, sent.as_ref(), intent, tool, &ctx)
        });
        Ok(Ended {
            outcome,
            path,
            attempt: ctx.attempt,
            fault,
            refusal_trusted,
            minted,
        })
    }

    /// The refusal of `request` on `route` before the tool resolves, or
    /// `None` when the call may run.
    ///
    /// The second checks run first, then the checks of the route (issue
    /// #3037). A refusal after an earlier start is the fault path P3,
    /// unless the class proves the repeat safe.
    fn refusal(
        &self,
        tool: &dyn Tool,
        live: Option<&CallClass>,
        request: &ToolCallRequest,
        route: Route,
        earlier_starts: u32,
    ) -> Option<Ended> {
        let refused = self
            .second_checks(tool, live, request)
            .or_else(|| route.checks(tool, request, |text| self.error_outcome(text)))?;
        let class = live
            .cloned()
            .unwrap_or_else(|| recorded_class(Some(tool), BASE_VOCAB));
        let doubted = self.doubted(earlier_starts);
        if refused_path(doubted, class.confined, trusted_read(&class)) == CallPath::Rerun {
            let attempt = earlier_starts.saturating_add(1);
            return Some(Ended::rerun(self.error_outcome(RERUN_REFUSAL), attempt));
        }
        Some(refused)
    }

    /// The end of a call whose `tool` returned `err`, which asks for no
    /// authorization.
    ///
    /// A refusal of an imported tool, or one marked not sent, proves only
    /// that this attempt sent nothing. An earlier start may have sent the
    /// forward and then lost its worker. So the refusal reads as a harness
    /// refusal after an earlier start does: the fault path P3, unless the
    /// class proves the repeat safe (V12). A compiled-in tool keeps basis 4.
    fn tool_failure(
        &self,
        tool: &dyn Tool,
        live: Option<&CallClass>,
        err: &AgentError,
        earlier_starts: u32,
    ) -> Failure {
        let imported = err.was_not_sent() || crate::mcp_import::imported(tool).is_some();
        if err.kind() == ErrorKind::Refused && imported {
            let class = live
                .cloned()
                .unwrap_or_else(|| recorded_class(Some(tool), BASE_VOCAB));
            let doubted = self.doubted(earlier_starts);
            if refused_path(doubted, class.confined, trusted_read(&class)) == CallPath::Rerun {
                return Failure {
                    outcome: self.error_outcome(RERUN_REFUSAL),
                    path: CallPath::Rerun,
                    refusal_trusted: true,
                    fault: true,
                };
            }
        }
        Failure {
            outcome: self.error_outcome(err.message()),
            path: error_path(err),
            refusal_trusted: outcome::refusal_trusted(tool, err),
            fault: false,
        }
    }

    /// The second checks of the decision, in the tool-call activity. Each
    /// refusal is a harness refusal before dispatch: basis 1.
    ///
    /// The decision and the call can run on workers with different tool
    /// lists, for example in a deploy. So the activity checks again.
    fn second_checks(
        &self,
        tool: &dyn Tool,
        live: Option<&CallClass>,
        request: &ToolCallRequest,
    ) -> Option<Ended> {
        // A live probe runs only its effects (issue #2378). The check is in
        // the activity, so no policy decision can change it.
        if let Some(effects) = &request.probe_effects
            && (!effects.contains(&tool.effect()) || tool.name() == MEMORY_TOOL)
        {
            // The memory of the scope belongs to the source. A note would
            // show in the prompt of each later run, so a probe never writes
            // one, as for the workspace head.
            return Some(Ended::refused(ToolOutcome::probe_refused(tool.effect())));
        }
        // A second check of the read-only rule. The decision and the call can
        // run on workers with different tool lists, for example in a deploy.
        if request.read_only && tool.effect() >= ToolEffect::Write {
            return Some(Ended::refused(
                self.error_outcome("this run may only read data"),
            ));
        }
        // The same reason applies to the effect set of a draw (issue #2439).
        if let Some(effects) = &request.allowed_effects
            && !effects.contains(&tool.effect())
        {
            return Some(Ended::refused(
                self.error_outcome(&effect_refusal(tool.effect())),
            ));
        }
        // The same reason applies to the flow labels. A tool that gained a
        // label after the decision did not pass the flow rules with it.
        if let Some(recorded) = &request.labels
            && !call_labels(Some(tool)).is_subset(recorded)
        {
            return Some(Ended::refused(self.error_outcome(
                "the tool labels changed after the decision; call the tool again",
            )));
        }
        // The decision read the bound on another worker. Under `Enforce` a
        // live class above it does not run. Under `Shadow` the call runs,
        // and its outcome records the excess.
        if let Some(refusal) = request
            .rev
            .as_ref()
            .zip(live)
            .and_then(|(rev, live)| recheck(rev, live))
        {
            return Some(Ended::refused(self.error_outcome(refusal)));
        }
        None
    }

    /// Whether a call to `tool` may run after `earlier_starts` earlier
    /// starts (V11, issue #3020).
    ///
    /// A first start always runs, and so does each start under
    /// [`rerun_in_doubt`](Self::rerun_in_doubt). A re-run reads the trusted
    /// bases from the class that its outcome kind reads. That is the live
    /// class of an opted-in call, or the class at the base vocab.
    fn may_run_again(
        &self,
        tool: &dyn Tool,
        live: Option<&CallClass>,
        earlier_starts: u32,
    ) -> bool {
        if self.doubted(earlier_starts) == 0 {
            return true;
        }
        let class = live
            .cloned()
            .unwrap_or_else(|| recorded_class(Some(tool), BASE_VOCAB));
        may_execute(
            earlier_starts,
            class.confined,
            trusted_read(&class),
            tool.idempotent(),
        )
    }

    /// The outcome of a call whose tool returned `output`, and its path.
    ///
    /// With `saved`, the call saves its workspace change first. The save cap
    /// drops the change after a result, so that is the post-execute discard
    /// (issue #3017).
    ///
    /// A retryable save failure is the fault path P2 (issue #3019). A
    /// `confined` tool keeps the retryable error, so the workflow runs it
    /// again from the same head. Its only effect was the dropped change. Any
    /// other tool may have acted outside the workspace. Its call returns the
    /// output with [`NOT_SAVED_NOTE`] and no head, so it never runs again.
    async fn kept(
        &self,
        output: &serde_json::Value,
        saved: Option<(&WorkspaceMount, &WorkspaceHandle)>,
        deadline: Option<tokio::time::Instant>,
        confined: bool,
    ) -> Result<Kept, String> {
        let text = truncate(&output.to_string(), self.tool_output_limit);
        let Some((mount, handle)) = saved else {
            return Ok(Kept::new(ToolOutcome::ok(fit_result(
                text,
                self.max_result_bytes,
            ))));
        };
        match self.save_workspace(mount, handle, deadline).await? {
            Saved::Head(head) => {
                let mut outcome = ToolOutcome::ok(fit_result(text, self.max_result_bytes));
                outcome.workspace = head;
                Ok(Kept::new(outcome))
            }
            Saved::Refused(cap) => Ok(Kept {
                outcome: self.error_outcome(&cap),
                path: CallPath::Discarded,
                unsaved: false,
            }),
            Saved::Failed(failure) if confined => Err(failure),
            Saved::Failed(_) => Ok(Kept {
                outcome: ToolOutcome::ok(not_saved(text, self.max_result_bytes)),
                path: CallPath::Discarded,
                unsaved: true,
            }),
        }
    }

    /// The outcome of a call whose tool asks for an authorization (issue
    /// #2954), and its path.
    ///
    /// A request that fails its check is a plain error, so the loop never
    /// parks on it. So is a request whose outcome does not fit the result
    /// cap, because the engine would refuse the activity result. The content
    /// is the refusal that the model reads when the call does not run again.
    /// A refused request is a refused authorization: the tool asks before it
    /// acts, so the call took no effect (issue #3017).
    fn authorization_outcome(&self, err: &AgentError) -> (ToolOutcome, CallPath) {
        let Some(request) = err.authorization() else {
            return (self.error_outcome(err.message()), CallPath::ToolError);
        };
        match request.clone().checked() {
            Ok(request) => {
                let mut outcome = ToolOutcome::error(AUTHORIZATION_REQUIRED);
                outcome.content = request.refusal("the account is not connected");
                outcome.authorization = Some(request);
                let fits = outcome.content.len() <= max_tool_result_bytes(self.max_result_bytes)
                    && !crate::bounds::exceeds_bytes(&outcome, self.max_result_bytes);
                if fits {
                    (outcome, CallPath::Authorization)
                } else {
                    (
                        self.error_outcome(AUTHORIZATION_TOO_LARGE),
                        CallPath::AuthorizationRefused,
                    )
                }
            }
            Err(why) => (self.error_outcome(&why), CallPath::AuthorizationRefused),
        }
    }

    /// Reconcile one call whose outcome is unknown (issue #3023).
    ///
    /// The activity repeats the harness checks of the call: the mandate,
    /// the tool name and the second checks. It then asks
    /// [`Tool::reconcile`] with the key of the call and the recorded attempt
    /// plus one. The reconcile gets no workspace, so it never moves the
    /// head. It gets the recorded capture of the call, if the request holds
    /// one (issue #3042).
    ///
    /// A compensable call has a capture or an undo intent. Its answer goes
    /// through the `IfPresent` rule (V19). A `NotLanded` stays only under a
    /// strong [`KeyPlacement`](crate::reversibility::KeyPlacement) at the
    /// pre-call state. A token stays only on a proof of presence by key, and
    /// only when it names the forward key. Each other call keeps no token.
    ///
    /// The outcome kind carries the answer. `Landed` is `Effect`, with the
    /// output cut like any result. `NotLanded` is `NoEffect`. `Unknowable`,
    /// a failed check, a tool that does not reconcile and an error that is
    /// not retryable are `Unknown`. The reason of `Unknowable` goes to
    /// tracing only.
    ///
    /// # Errors
    ///
    /// A retryable [`ErrorKind`] and a reconcile past its budget return a
    /// retryable error, so the retry policy of the activity runs it again.
    /// Its `schedule_to_close` ends the retries.
    pub async fn tool_reconcile(
        &self,
        request: ReconcileRequest,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<ToolOutcome, String> {
        let ReconcileRequest {
            call: request,
            unknown,
            capture,
        } = request;
        let mut builtins = self.builtins_labelled(
            request.memory_scope.as_ref(),
            std::iter::empty(),
            &request.flow_labels,
        );
        if request.skill.is_some() {
            builtins.push(Arc::new(SkillTool));
        }
        let name = request.call.name.clone();
        let unresolved = |why: &str| {
            tracing::info!(tool = %name, reason = %why, "the reconcile cannot tell");
            Ok(self.reconciled(ToolOutcome::error(OUTCOME_UNKNOWN), OutcomeKind::Unknown))
        };
        if !permits(&builtins, request.allowed_tools.as_ref(), &name) {
            return unresolved("the tool is not in the mandate");
        }
        let Some(tool) = self.visible(&builtins).find(|tool| tool.name() == name) else {
            return unresolved("the tool is unknown");
        };
        if !tool.reconciles() {
            return unresolved("the tool does not reconcile");
        }
        // A compensable call comes from a run that passed the phase 3
        // patch, so it reads the lift (issue #3052).
        let lifted = self.lifts(capture.is_some() || request.undo_intent.is_some());
        let live = request
            .rev
            .as_ref()
            .map(|rev| recorded_class_in(Some(tool), rev.vocab, lifted));
        if self.second_checks(tool, live.as_ref(), &request).is_some() {
            return unresolved("a harness check refused the call");
        }
        // The reconcile keeps the report reserve of its own attempt, as the
        // save of a call does (issue #3018). It also keeps the cancel grace.
        // A reconcile that ignores its cancellation then still ends before
        // the report reserve, so the engine reads the retryable error and
        // not a timeout.
        let budget = self.stage_budget(deadline, RECONCILE_RESERVE);
        let call_cancel = cancel.child_token();
        // A compensable call keeps the answer of its reconcile only on proof
        // by key (V19, issue #3042). Any other call keeps the phase 2
        // contract, and its token goes.
        let compensable = routes_to_effect(
            capture.is_some(),
            request.precondition.as_ref(),
            request.undo_intent,
        );
        let wants_token = request.undo_intent == Some(UndoIntent::Token) && tool.compensates();
        let call = request.call;
        // A reconcile can run the forward again. So it keeps the entry
        // digest of the forward, and the adapter of an imported tool checks
        // it as on the effect route (issue #3061).
        let ctx = ToolContext {
            session_id: request.session_id,
            step: request.step,
            cancel: call_cancel.clone(),
            deadline: deadline.map(|_| tokio::time::Instant::now() + budget),
            principal: request.principal,
            authorization_waits: request.authorization_waits,
            approval: request.approval,
            attempt: unknown.attempt.saturating_add(1),
            undo_deadline: compensable
                .then(|| self.deadline_at(Timestamp::now()))
                .flatten(),
            entry_digest: request.entry_digest,
            ..ToolContext::new(RunId::new(request.run_id), call.id)
        };
        let answer = bounded(
            tool.reconcile(call.arguments, capture.as_ref(), &ctx),
            budget,
            &call_cancel,
        )
        .await;
        let forward_key = ctx.effect_key();
        let against = compensable.then_some(Against {
            placement: tool.key_placement(),
            capture: capture.as_ref(),
            forward_key: &forward_key,
            wants_token,
        });
        match answer.map(|answer| answer.map(|reconciled| checked_answer(reconciled, against))) {
            Ok(Ok(Checked::Landed { output, undo })) => {
                let text = truncate(&output.to_string(), self.tool_output_limit);
                let outcome = ToolOutcome::ok(fit_result(text, self.max_result_bytes));
                Ok(self.landed(outcome, undo, tool, &ctx, deadline).await)
            }
            Ok(Ok(Checked::NotLanded)) => Ok(self.reconciled(
                self.error_outcome("the call did not land"),
                OutcomeKind::NoEffect,
            )),
            Ok(Ok(Checked::Unknowable { reason })) => unresolved(&reason),
            Ok(Err(err)) if err.kind().is_retryable() => Err(ActivityFailure::retryable(
                RECONCILE_FAILED,
                err.to_string(),
            )
            .into_error_payload()),
            Ok(Err(err)) => unresolved(&err.to_string()),
            Err(TimedOut) => Err(ActivityFailure::retryable(
                RECONCILE_FAILED,
                format!("the reconcile did not finish within {budget:?}"),
            )
            .into_error_payload()),
        }
    }

    /// A reconcile result of `kind` that fits the result cap. A cap too
    /// small for the kind drops it, and the workflow reads the call as
    /// unresolved.
    fn reconciled(&self, mut outcome: ToolOutcome, kind: OutcomeKind) -> ToolOutcome {
        outcome.kind = Some(kind);
        fit_recorded(&mut outcome, self.max_result_bytes);
        outcome
    }

    /// Capture one call before it runs (issue #3036).
    ///
    /// The activity repeats the harness checks of the call first: the
    /// opt-in, the mandate, the tool name, the capture flag and the second
    /// checks. Only then does it ask [`Tool::classify`], with the edited
    /// arguments of the call. The capture gets no workspace and no
    /// precondition.
    ///
    /// The result is a [`Captured`]. A refused check is a refusal with a
    /// fixed code. So is a tool error that is not retryable. So is a capture
    /// that breaks a rule of the shapes. A capture over [`capture_limit`] is
    /// refused as [`CAPTURE_TOO_LARGE`], so its before-image is never
    /// recorded. The workflow then runs nothing.
    ///
    /// # Errors
    ///
    /// A retryable [`ErrorKind`] and a capture past its budget return a
    /// retryable error, so the retry policy of the activity runs it again.
    /// The workflow reads a failed activity as a refusal.
    pub async fn tool_capture(
        &self,
        request: CaptureRequest,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Captured, String> {
        let CaptureRequest { call: request } = request;
        let mut builtins = self.builtins_labelled(
            request.memory_scope.as_ref(),
            std::iter::empty(),
            &request.flow_labels,
        );
        if request.skill.is_some() {
            builtins.push(Arc::new(SkillTool));
        }
        let name = request.call.name.clone();
        let refused = |code: &str, why: &str| {
            tracing::info!(tool = %name, reason = %why, code, "the capture was refused");
            Ok(Captured::refused(code))
        };
        // Only an opted-in call is captured. The workflow sends the class
        // bound of each such call.
        let Some(rev) = request.rev.as_ref() else {
            return refused(CAPTURE_REFUSED, "the call did not opt in");
        };
        if !permits(&builtins, request.allowed_tools.as_ref(), &name) {
            return refused(CAPTURE_REFUSED, "the tool is not in the mandate");
        }
        let Some(tool) = self.visible(&builtins).find(|tool| tool.name() == name) else {
            return refused(CAPTURE_REFUSED, "the tool is unknown");
        };
        // The turn listed the call, but the live tool can differ in a
        // deploy. A tool that no longer captures runs nothing.
        if !tool.captures() || tool.uses_workspace() {
            return refused(CAPTURE_REFUSED, "the tool does not capture");
        }
        // Only a run where phase 3 acts captures, so the live
        // class reads the lift (issue #3052).
        let live = recorded_class_in(Some(tool), rev.vocab, self.lifts(true));
        if self.second_checks(tool, Some(&live), &request).is_some() {
            return refused(CAPTURE_REFUSED, "a harness check refused the call");
        }
        // The capture keeps the cancel grace and the report reserve of its
        // own attempt, as a reconcile does. A capture that ignores its
        // cancellation then still ends inside `start_to_close`.
        let budget = self.stage_budget(deadline, RECONCILE_RESERVE);
        let call_cancel = cancel.child_token();
        let call = request.call;
        // The window counts from the call. A remote copy must expire by the
        // deadline (issues #3033 and #3047).
        let undo_deadline = self.deadline_at(Timestamp::now());
        let ctx = ToolContext {
            session_id: request.session_id,
            step: request.step,
            cancel: call_cancel.clone(),
            deadline: deadline.map(|_| tokio::time::Instant::now() + budget),
            principal: request.principal,
            authorization_waits: request.authorization_waits,
            approval: request.approval,
            undo_deadline,
            ..ToolContext::new(RunId::new(request.run_id), call.id)
        };
        let answer = bounded(tool.classify(call.arguments, &ctx), budget, &call_cancel).await;
        match answer {
            Ok(Ok(classified)) => {
                // A refused capture records nothing. So its remote copy
                // would stay where erasure cannot find it, and the harness
                // deletes it now (issue #3047).
                let copy = classified.before().and_then(BeforeImage::remote_copy);
                let refused_copy = async |code: &str, why: &str| {
                    if let Some(copy) = &copy
                        && let Err(left) = self.discard_one(tool, copy, &ctx, deadline).await
                    {
                        tracing::warn!(tool = %name, reason = %left, "a refused remote copy stays");
                    }
                    refused(code, why)
                };
                if let Err(code) = check_capture(&classified) {
                    return refused_copy(code, "the capture breaks a rule of its shape").await;
                }
                if copy
                    .as_ref()
                    .is_some_and(|copy| !copy_in_time(copy, undo_deadline))
                {
                    return refused_copy(
                        CAPTURE_LATE_EXPIRY,
                        "the remote copy expires after the undo deadline",
                    )
                    .await;
                }
                // A target outside the workspace is `Clean` only with a fence
                // that the forward carries. Otherwise it is `Residue` at most
                // (issue #3039). The fence must be the one that the tool
                // declares, so the lint sees it (issue #3040).
                let mut classified = fence_capture(classified, &ctx.effect_key(), tool.fence());
                // A tool that cannot delete its remote copy is `Residue` at
                // most (issue #3047).
                if copy.is_some() && !tool.discards_before_image() {
                    let capped = kernel::fenced_class(classified.class(), Fence::None);
                    classified = classified.with_class(capped);
                }
                let captured = Captured::classified(classified);
                if crate::bounds::json_len(&captured) > capture_limit(self.max_result_bytes) {
                    return refused_copy(CAPTURE_TOO_LARGE, "the capture does not fit its limit")
                        .await;
                }
                Ok(captured)
            }
            Ok(Err(err)) if err.kind().is_retryable() => Err(ActivityFailure::retryable(
                CAPTURE_FAILED_TYPE,
                err.to_string(),
            )
            .into_error_payload()),
            Ok(Err(err)) => refused(CAPTURE_FAILED, &err.to_string()),
            Err(TimedOut) => Err(ActivityFailure::retryable(
                CAPTURE_FAILED_TYPE,
                format!("the capture did not finish within {budget:?}"),
            )
            .into_error_payload()),
        }
    }

    #[cfg(feature = "eval")]
    pub(crate) const fn workspace_store_opt(&self) -> Option<&WorkspaceStore> {
        self.workspace.as_ref()
    }

    /// The workspace store, or a non-retryable error.
    fn workspace_store(&self) -> Result<&WorkspaceStore, String> {
        self.workspace.as_ref().ok_or_else(|| {
            ActivityFailure::non_retryable(
                "WorkspaceStoreMissing",
                "the agent has a workspace, but no workspace store is installed: call AgentHarness::workspace",
            )
            .into_error_payload()
        })
    }

    /// Load the head of `mount` for one tool call (issue #2274).
    ///
    /// A store failure retries the activity. A missing or changed snapshot
    /// fails it, because the head is lost. The load ends before the save
    /// reserve of the attempt (issue #3018).
    async fn open_workspace(
        &self,
        mount: &WorkspaceMount,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<WorkspaceHandle, String> {
        let store = self.workspace_store()?;
        let budget = self.stage_budget(deadline, SAVE_RESERVE);
        let workspace = tokio::time::timeout(budget, store.load(mount))
            .await
            .map_err(|_| workspace_timeout())?
            .map_err(|err| workspace_failure(&err))?;
        Ok(WorkspaceHandle::new(workspace))
    }

    /// Save the workspace of a call that changed it (issue #2274).
    ///
    /// [`Saved`] names each answer. `Err` is a missing store or a store
    /// error that is not retryable. It fails the activity, and the call does
    /// not run again.
    ///
    /// The save ends [`REPORT_RESERVE`] before the deadline of the attempt,
    /// so a slow store fails inside `start_to_close` (issue #3018).
    async fn save_workspace(
        &self,
        mount: &WorkspaceMount,
        handle: &WorkspaceHandle,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Saved, String> {
        let workspace = handle.snapshot();
        if !workspace.is_dirty() {
            return Ok(Saved::Head(None));
        }
        let store = self.workspace_store()?;
        let save = store.save(&mount.scope, mount.generation, &workspace);
        let budget = self.stage_budget(deadline, REPORT_RESERVE);
        match tokio::time::timeout(budget, save).await {
            Err(_) => Ok(Saved::Failed(workspace_timeout())),
            Ok(Ok(head)) => Ok(Saved::Head(Some(head))),
            Ok(Err(err)) if err.kind() == ErrorKind::Tool => {
                Ok(Saved::Refused(err.message().to_owned()))
            }
            Ok(Err(err)) if err.kind().is_retryable() => Ok(Saved::Failed(workspace_failure(&err))),
            Ok(Err(err)) => Err(workspace_failure(&err)),
        }
    }

    /// Delete the snapshots of the scope of `mount` that are older than its
    /// head (issue #2274). With no head, delete those below the generation
    /// of `mount`. Returns the number deleted.
    ///
    /// # Errors
    ///
    /// Returns a non-retryable error when no store is installed, and the
    /// store error otherwise.
    pub async fn workspace_retain(&self, mount: WorkspaceMount) -> Result<u64, String> {
        let store = self.workspace_store()?;
        let deleted = match &mount.head {
            Some(head) => store.retain(&mount.scope, head).await,
            None => store.reset(&mount.scope, mount.generation).await,
        };
        deleted.map_err(|err| model_failure(&err))
    }

    /// The highest generation of a key in `scope` (issue #2274), or 0. With
    /// no store installed it is 0.
    ///
    /// # Errors
    ///
    /// Returns the store error.
    pub async fn workspace_floor(&self, scope: &str) -> Result<u64, String> {
        let Some(store) = &self.workspace else {
            return Ok(0);
        };
        store
            .highest_generation(scope)
            .await
            .map_err(|err| model_failure(&err))
    }

    /// Delete every snapshot of the scope of `mount` below its generation
    /// (issue #2274). Returns the number deleted. With no store installed
    /// it deletes nothing, so an erase of an agent with no workspace
    /// succeeds.
    ///
    /// # Errors
    ///
    /// Returns the store error.
    pub async fn workspace_reset(&self, mount: WorkspaceMount) -> Result<u64, String> {
        let Some(store) = &self.workspace else {
            return Ok(0);
        };
        store
            .reset(&mount.scope, mount.generation)
            .await
            .map_err(|err| model_failure(&err))
    }

    /// The result of a `load_skill` call (issue #2373). The body is cut like
    /// any tool result. A missing skill is an error that the model reads.
    /// The harness answers both, so a missing skill is a harness refusal
    /// (issue #3017).
    fn skill_outcome(&self, lookup: SkillLookup, arguments: &serde_json::Value) -> Ended {
        match (lookup, crate::skill::requested(arguments)) {
            (SkillLookup::Found(body), _) => Ended {
                outcome: ToolOutcome::ok(fit_result(
                    truncate(&body, self.tool_output_limit),
                    self.max_result_bytes,
                )),
                path: CallPath::Succeeded,
                attempt: FIRST_ATTEMPT,
                fault: false,
                refusal_trusted: true,
                minted: None,
            },
            (SkillLookup::Missing, Some(name)) => Ended::refused(self.error_outcome(&format!(
                "no skill named {:?}; the system prompt lists the skills",
                truncate(name, crate::mesh::MAX_NAME_LEN)
            ))),
            (SkillLookup::Missing, None) => {
                Ended::refused(self.error_outcome("load_skill needs a string argument \"name\""))
            }
        }
    }

    /// The time budget of one stage of a tool call that must end `reserve`
    /// before `deadline` (issue #3018).
    ///
    /// It is the tool time budget, or less when the deadline is nearer. A
    /// deadline shorter than four reserves keeps a quarter of the time left
    /// as the reserve. With no deadline it is the tool time budget.
    fn stage_budget(&self, deadline: Option<tokio::time::Instant>, reserve: Duration) -> Duration {
        let Some(deadline) = deadline else {
            return self.tool_timeout;
        };
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let reserve = reserve.min(left / RESERVE_SHARE);
        self.tool_timeout.min(left.saturating_sub(reserve))
    }

    /// The content of a call to `tool` whose outcome is unknown (issue
    /// #3018).
    ///
    /// It names the tool and tells the model not to call it again for the
    /// same purpose. A content that does not fit the result cap keeps only
    /// [`OUTCOME_UNKNOWN`].
    ///
    /// The text promises no check. Only an `Enforce` run with the phase 2
    /// patch reconciles the call, and the workflow then replaces the text.
    fn unknown_content(&self, tool: &str) -> String {
        let detail = format!(
            "{} may have taken effect. Do not call it again for this.",
            truncate(tool, crate::mesh::MAX_NAME_LEN)
        );
        let content = serde_json::json!({ "error": OUTCOME_UNKNOWN, "detail": detail }).to_string();
        if content.len() <= max_tool_result_bytes(self.max_result_bytes) {
            content
        } else {
            self.error_outcome(OUTCOME_UNKNOWN).content
        }
    }

    /// An error result whose recorded outcome fits the result cap.
    ///
    /// The message is escaped twice: once into the error JSON, and once as
    /// the outcome content. One byte can grow to twelve, so the message keeps
    /// a twelfth of the cap.
    fn error_outcome(&self, message: &str) -> ToolOutcome {
        let message = truncate(message, self.tool_output_limit);
        let max = max_error_bytes(self.max_result_bytes);
        ToolOutcome::error(&cut_bytes(message, max))
    }

    /// Load the memory of `scope` and render it as the frozen snapshot.
    ///
    /// # Errors
    ///
    /// Returns a non-retryable error when no store is installed, and the
    /// store error otherwise.
    pub async fn memory_snapshot(&self, scope: MemoryScope) -> Result<MemorySnapshot, String> {
        let Some(store) = &self.memory else {
            return Err(ActivityFailure::non_retryable(
                "MemoryStoreMissing",
                "the run has a memory scope, but no memory store is installed: call AgentHarness::memory",
            )
            .into_error_payload());
        };
        let blocks = tokio::time::timeout(self.hook_timeout, store.load(&scope))
            .await
            .map_err(|_| self.hook_timed_out("MemoryTimeout", "the memory store"))?
            .map_err(|err| model_failure(&err))?;
        // The labels go with the text, so a cut text keeps every label.
        Ok(match MemorySnapshot::of(&blocks) {
            MemorySnapshot::Text(text) => {
                MemorySnapshot::Text(fit_result(text, self.max_result_bytes))
            }
            MemorySnapshot::Labelled { text, labels } => MemorySnapshot::Labelled {
                text: fit_result(text, self.max_result_bytes),
                labels,
            },
        })
    }

    /// Clear the memory of `scope`.
    ///
    /// # Errors
    ///
    /// Returns a non-retryable error when no store is installed, and the
    /// store error otherwise.
    pub async fn memory_reset(&self, scope: MemoryScope) -> Result<(), String> {
        let store = self.memory_for_reset()?;
        tokio::time::timeout(self.hook_timeout, store.clear(&scope))
            .await
            .map_err(|_| self.hook_timed_out("MemoryTimeout", "the memory store"))?
            .map_err(|err| model_failure(&err))
    }

    /// The entries that the memory of `scope` holds. The reset of a durable
    /// agent records the count before the clear, so a retried clear keeps
    /// it.
    ///
    /// # Errors
    ///
    /// The errors of [`memory_reset`](Self::memory_reset), and a failed
    /// read.
    pub async fn memory_count(&self, scope: MemoryScope) -> Result<u64, String> {
        let store = self.memory_for_reset()?;
        Ok(tokio::time::timeout(self.hook_timeout, store.load(&scope))
            .await
            .map_err(|_| self.hook_timed_out("MemoryTimeout", "the memory store"))?
            .map_err(|err| model_failure(&err))?
            .iter()
            .map(|block| block.entries.len() as u64)
            .sum())
    }

    /// The memory store of a reset. A missing store is a non-retryable
    /// error, because a reset must not report a clear that did not happen.
    fn memory_for_reset(&self) -> Result<&Arc<dyn MemoryStore>, String> {
        self.memory.as_ref().ok_or_else(|| {
            ActivityFailure::non_retryable(
                "MemoryStoreMissing",
                "the agent has a memory scope, but no memory store is installed: call AgentHarness::memory",
            )
            .into_error_payload()
        })
    }

    /// Send one report to the delivery.
    ///
    /// # Errors
    ///
    /// Returns the delivery error. A retryable kind retries, and so does a
    /// send over its time budget.
    pub async fn deliver(&self, report: Report) -> Result<(), String> {
        tokio::time::timeout(self.hook_timeout, self.delivery.deliver(&report))
            .await
            .map_err(|_| self.hook_timed_out("DeliveryTimeout", "the delivery"))?
            .map_err(|err| model_failure(&err))
    }

    /// Send the notice of one parked call to the delivery.
    ///
    /// The deadline is the clock of this worker plus the timeout of the call.
    ///
    /// # Errors
    ///
    /// Returns the delivery error. A retryable kind retries, and so does a
    /// send over its time budget.
    pub async fn notify_approval(&self, call: ParkedCall) -> Result<(), String> {
        let notice = call.notice(Timestamp::now());
        tokio::time::timeout(self.hook_timeout, self.delivery.notify_approval(&notice))
            .await
            .map_err(|_| self.hook_timed_out("ApprovalNoticeTimeout", "the approval notice"))?
            .map_err(|err| model_failure(&err))
    }

    /// Send the notice of one connect wait to the delivery (issue #2954).
    ///
    /// The deadline is the clock of this worker plus the timeout of the wait.
    ///
    /// # Errors
    ///
    /// Returns the delivery error. A retryable kind retries, and so does a
    /// send over its time budget.
    pub async fn notify_authorization(&self, wait: ParkedAuthorization) -> Result<(), String> {
        let notice = wait.notice(Timestamp::now());
        tokio::time::timeout(
            self.hook_timeout,
            self.delivery.notify_authorization(&notice),
        )
        .await
        .map_err(|_| self.hook_timed_out("AuthorizationNoticeTimeout", "the authorization notice"))?
        .map_err(|err| model_failure(&err))
    }

    /// Ask the precheck whether a heartbeat tick should run. With no
    /// precheck, every tick runs. A precheck over its time budget skips the
    /// tick.
    ///
    /// # Errors
    ///
    /// This method returns `Ok` for every answer. The `Result` matches the
    /// activity signature.
    pub async fn precheck_tick(&self, task: HeartbeatTask) -> Result<bool, String> {
        let Some(precheck) = &self.precheck else {
            return Ok(true);
        };
        let answer = tokio::time::timeout(self.hook_timeout, precheck.should_run(&task)).await;
        Ok(answer.unwrap_or_else(|_| {
            tracing::warn!(
                budget = ?self.hook_timeout,
                "heartbeat precheck timed out; the tick is skipped"
            );
            false
        }))
    }

    fn hook_timed_out(&self, kind: &str, what: &str) -> String {
        ActivityFailure::retryable(
            kind,
            format!("{what} did not answer within {:?}", self.hook_timeout),
        )
        .into_error_payload()
    }

    /// The tools that the crate provides for one call: the memory tool, and
    /// a stand-in for each tool the workflow handles itself.
    fn builtins(
        &self,
        scope: Option<&MemoryScope>,
        extra: impl Iterator<Item = ToolDefinition>,
    ) -> Vec<Arc<dyn Tool>> {
        self.builtins_labelled(scope, extra, &BTreeSet::new())
    }

    /// [`builtins`](Self::builtins), with the flow labels that a memory
    /// write keeps (issue #2272).
    fn builtins_labelled(
        &self,
        scope: Option<&MemoryScope>,
        extra: impl Iterator<Item = ToolDefinition>,
        labels: &BTreeSet<String>,
    ) -> Vec<Arc<dyn Tool>> {
        let memory = self.memory.as_ref().zip(scope).map(|(store, scope)| {
            Arc::new(MemoryTool::new(Arc::clone(store), scope.clone()).with_labels(labels.clone()))
                as _
        });
        memory
            .into_iter()
            .chain(extra.map(|definition| Arc::new(WorkflowTool(definition)) as _))
            .collect()
    }

    /// The visible tools that `allowed` permits.
    fn permitted<'a>(
        &'a self,
        builtins: &'a [Arc<dyn Tool>],
        allowed: Option<&'a BTreeSet<String>>,
    ) -> impl Iterator<Item = &'a dyn Tool> {
        self.visible(builtins)
            .filter(move |tool| permits(builtins, allowed, tool.name()))
    }

    /// The built-in tools, then each app tool whose name no built-in takes.
    ///
    /// A built-in wins a name clash. Two tools with one name would make many
    /// providers refuse the request. Under a mandate, the built-ins always
    /// hold `delegate`, so the name stays reserved.
    fn visible<'a>(&'a self, builtins: &'a [Arc<dyn Tool>]) -> impl Iterator<Item = &'a dyn Tool> {
        // With a store installed, `memory` stays reserved even when this run
        // gets no memory tool. An app tool of that name could otherwise slip
        // past the memory-write opt-in.
        let reserved = self.memory.is_some();
        // `load_skill` is always reserved. An app tool of that name could
        // otherwise answer a call that the model makes for a skill.
        let taken = move |name: &str| {
            (reserved && name == MEMORY_TOOL)
                || name == LOAD_SKILL_TOOL
                || builtins.iter().any(|tool| tool.name() == name)
        };
        builtins.iter().map(AsRef::as_ref).chain(
            self.tools
                .iter()
                .map(AsRef::as_ref)
                .filter(move |tool| !taken(tool.name())),
        )
    }
}

/// What bounds the decisions of one turn.
struct Scope<'a> {
    /// Apply the read-only rules on top of the policy.
    read_only: bool,
    /// The built-in tools of the turn.
    builtins: &'a [Arc<dyn Tool>],
    /// The harness tools that the mandate permits. `None` means every tool.
    allowed: Option<&'a BTreeSet<String>>,
    /// The flow labels that the run tree exercised before the turn.
    exercised: &'a BTreeSet<String>,
    /// The flow rules that a person released before the turn.
    released: &'a Released,
    /// The tool effects that the run may run. `None` allows each effect.
    allowed_effects: Option<&'a BTreeSet<ToolEffect>>,
    /// The reversibility input of an opted-in turn (issue #2999).
    rev: Option<&'a RevTurn>,
    /// The clock of the activity. It decides waiver expiry once per turn
    /// (issue #3001).
    now: Timestamp,
}

/// The input of the table layer of one turn (issues #2999 and #3001).
struct Table<'a> {
    /// The reversibility input of the turn.
    rev: &'a RevTurn,
    /// The waivers of the turn that the harness holds.
    waivers: &'a [Waiver],
    /// The clock of the activity.
    now: Timestamp,
}

impl Table<'_> {
    /// The decision of a call of class `class` after the table layer and
    /// the speculative rule (issue #3008). The app layers decided `app`.
    ///
    /// `key` is the live key of the tool, which a waiver must name. It is
    /// `None` for an unknown tool and for an imported tool with no live
    /// entry digest (issue #3058).
    ///
    /// When a live waiver lowers the cell, the index of the call joins
    /// `turn.waived`. The workflow reads that index back, so it computes
    /// the same table term on replay.
    fn layer(
        &self,
        turn: &mut ModelTurn,
        key: Option<&str>,
        class: &CallClass,
        app: ToolDecision,
    ) -> ToolDecision {
        let attended = self.rev.attended;
        let lifted = self.rev.compensation;
        let index = u32::try_from(turn.decisions.len());
        // An index that does not fit cannot be recorded, so it lowers
        // nothing.
        let lowered =
            index.is_ok() && waived(key, class, self.waivers, (attended, lifted), self.now);
        if let (true, Ok(index)) = (lowered, index) {
            turn.waived.push(index);
        }
        let modifiers = Modifiers {
            waived: lowered,
            attended,
            lifted,
        };
        let decision = with_table(self.rev.mode, app, class, modifiers);
        with_run_rules(self.rev.mode, decision, class, self.rev.speculative)
    }
}

/// The definition of `tool` that the model sees. Guidance replaces the
/// description of an app tool (issue #2373). A built-in keeps its own text.
/// The name, the schema and the effect never change.
fn guided(
    tool: &dyn Tool,
    builtins: &[Arc<dyn Tool>],
    guidance: &BTreeMap<String, String>,
) -> ToolDefinition {
    let mut definition = tool.definition();
    let builtin = builtins.iter().any(|other| other.name() == tool.name());
    if let Some(text) = guidance.get(tool.name()).filter(|_| !builtin) {
        definition.description.clone_from(text);
    }
    definition
}

/// Whether `name` is the name of a built-in tool of the crate.
fn is_builtin_name(name: &str) -> bool {
    matches!(name, LOAD_SKILL_TOOL | MEMORY_TOOL | DELEGATE_TOOL)
        || name == FOLLOWUP_TOOL
        || name == crate::sweep_tool::SWEEP_TOOL
}

/// Warn when an app tool takes the reserved name [`LOAD_SKILL_TOOL`]. The
/// harness never shows such a tool (issue #2373).
fn warn_reserved(tool: &dyn Tool) {
    if tool.name() == LOAD_SKILL_TOOL {
        tracing::warn!(
            tool = LOAD_SKILL_TOOL,
            "the name is reserved for skills; the harness never shows this app tool"
        );
    }
}

/// Whether the mandate permits the tool `name`.
///
/// The mandate never bounds a workflow tool, such as `delegate`. Its own
/// switch governs it. The `memory` tool writes state that later runs read,
/// so an allowlist must name it. The `load_skill` tool needs no entry
/// either. It reads only the skills of the run and changes nothing.
fn permits(builtins: &[Arc<dyn Tool>], allowed: Option<&BTreeSet<String>>, name: &str) -> bool {
    allowed.is_none_or(|allowed| allowed.contains(name))
        || (name != MEMORY_TOOL && builtins.iter().any(|tool| tool.name() == name))
}

/// The stricter of two decisions: a deny, then an approval, then an allow.
/// Two approvals keep the first reason.
pub(crate) fn strictest(first: ToolDecision, second: ToolDecision) -> ToolDecision {
    match (&first, &second) {
        (ToolDecision::Deny { .. }, _) => first,
        (_, ToolDecision::Deny { .. }) => second,
        (ToolDecision::RequireApproval { .. }, _) => first,
        (_, ToolDecision::RequireApproval { .. }) => second,
        _ => first,
    }
}

/// The tenant that scopes the response cache for one turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CacheTenant {
    /// The run has no tenant.
    None,
    /// The engine verified this tenant for the run.
    Verified(String),
    /// The task names this tenant.
    Declared(String),
    /// The turn skips the cache. For example, the activity cannot read the
    /// verified tenant.
    Skip,
}

impl CacheTenant {
    /// The tenant that a task field names, if any.
    pub(crate) fn declared(task: Option<&str>) -> Self {
        task.map_or(Self::None, |name| Self::Declared(name.to_owned()))
    }
}

/// Whether `tool` is the stand-in of a tool that the workflow runs itself.
fn stand_in(tool: &dyn Tool) -> bool {
    let any: &dyn std::any::Any = tool;
    any.is::<WorkflowTool>()
}

/// A tool that the workflow runs itself, such as `schedule_followup`.
///
/// The policy sees it as a known tool with the `Internal` effect. The harness
/// never runs it. Its reversibility class comes from the static table
/// [`WORKFLOW_TOOLS`](crate::reversibility::WORKFLOW_TOOLS), keyed by name
/// and task setting (issue #2991). So this stand-in declares nothing more.
#[derive(Debug)]
pub(crate) struct WorkflowTool(pub(crate) ToolDefinition);

impl Tool for WorkflowTool {
    fn name(&self) -> &str {
        &self.0.name
    }

    fn description(&self) -> &str {
        &self.0.description
    }

    fn input_schema(&self) -> serde_json::Value {
        self.0.input_schema.clone()
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Internal
    }

    fn execute<'a>(
        &'a self,
        _input: serde_json::Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<serde_json::Value, AgentError>> {
        // The stand-in never acts, so its error is a refusal (issue #3012).
        let err = AgentError::refused(format!(
            "{} runs in the workflow, not in the harness",
            self.0.name
        ));
        Box::pin(std::future::ready(Err(err)))
    }

    fn definition(&self) -> ToolDefinition {
        self.0.clone()
    }
}

/// The receivers of the live events of one model call (issue #2268).
struct Live<'a> {
    run_id: String,
    step: u32,
    /// The publisher of the activity, for a request that streams.
    publish: Option<&'a (dyn Fn(&LiveEvent) + Send + Sync)>,
    /// The live sink of the harness.
    sink: Option<&'a dyn LiveSink>,
}

impl Live<'_> {
    const fn is_on(&self) -> bool {
        self.publish.is_some() || self.sink.is_some()
    }

    fn send(&self, event: &LiveEvent) {
        if let Some(publish) = self.publish {
            publish(event);
        }
        if let Some(sink) = self.sink {
            sink.send(event);
        }
    }

    fn delta(&self, text: String) {
        self.send(&LiveEvent::Delta {
            run_id: self.run_id.clone(),
            step: self.step,
            text,
        });
    }
}

/// Map a provider failure to an activity error payload.
///
/// A rate limit, a transport fault, and a provider outage produced no answer.
/// A retry can succeed, so they retry. Every other kind fails at once.
/// The error type of a reconcile that failed for a transient cause, or
/// that ran past its budget (issue #3023). The retry policy of
/// `agent_tool_reconcile` runs it again.
pub const RECONCILE_FAILED: &str = "ReconcileFailed";

/// The error type of a transient capture failure (issue #3036).
///
/// A capture past its budget gives it too. The retry policy of
/// `agent_tool_capture` runs it again. The workflow reads a capture that
/// still fails as a refusal, so the call runs nothing.
pub const CAPTURE_FAILED_TYPE: &str = "CaptureFailed";

/// The retryable failure of a workspace load or save over its time budget.
/// The error type of a tool call whose workspace store timed out (issue
/// #2274). The workflow runs the call again from the same head.
pub(crate) const WORKSPACE_TIMEOUT: &str = "WorkspaceTimeout";

/// The error type of a tool call whose workspace store failed with an error
/// that a new try can fix (issue #2274). The workflow runs the call again.
pub(crate) const WORKSPACE_STORE_FAILED: &str = "WorkspaceStoreFailed";

/// The failure of a workspace store call. A retryable store error gets
/// [`WORKSPACE_STORE_FAILED`]. Any other keeps its own kind, so the call
/// does not run again.
fn workspace_failure(err: &AgentError) -> String {
    if err.kind().is_retryable() {
        ActivityFailure::retryable(WORKSPACE_STORE_FAILED, err.to_string()).into_error_payload()
    } else {
        model_failure(err)
    }
}

/// The attempt of a call that the harness answers before its context
/// exists. [`ToolContext::new`] starts at the same value.
const FIRST_ATTEMPT: u32 = 1;

/// The error text of a refused re-run (issue #3020). The tool-call
/// activity replaces it with the text of an unknown outcome.
const RERUN_REFUSAL: &str = "the call started before and may have taken effect";

/// A deadline shorter than this many reserves keeps a share of the time
/// left as its reserve instead (issue #3018).
const RESERVE_SHARE: u32 = 4;

/// A tool call that did not finish within its budget (issue #3018).
struct TimedOut;

/// Run `execution` for at most `budget` (issue #3018).
///
/// At the end of the budget `cancel` fires. The tool then gets a grace of
/// [`CANCEL_GRACE`], and at most a quarter of the budget, to stop. The
/// harness then drops it. A result inside the grace is dropped too: the
/// call already ran out of time, and the timeout decides its outcome.
async fn bounded<T>(
    execution: impl Future<Output = T>,
    budget: Duration,
    cancel: &CancellationToken,
) -> Result<T, TimedOut> {
    let mut execution = std::pin::pin!(execution);
    if let Ok(done) = tokio::time::timeout(budget, execution.as_mut()).await {
        return Ok(done);
    }
    cancel.cancel();
    let grace = CANCEL_GRACE.min(budget / RESERVE_SHARE);
    // The result is dropped, so a stop and an end of the grace look alike.
    let _ = tokio::time::timeout(grace, execution).await;
    Err(TimedOut)
}

/// The attempt of one tool call: its cancellation, its deadline and the
/// count of the earlier starts of its activity (issue #3020).
struct Started {
    cancel: CancellationToken,
    deadline: Option<tokio::time::Instant>,
    earlier_starts: u32,
}

/// The activity that runs a call (issue #3037).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    /// `agent_tool_call`: the tool runs [`Tool::execute`].
    Call,
    /// `agent_tool_effect`: the tool runs [`Tool::execute_effect`] with the
    /// precondition of the request.
    Effect,
}

impl Route {
    /// Whether this is the effect route.
    const fn effect(self) -> bool {
        matches!(self, Self::Effect)
    }

    /// Run `tool` on `input`: [`Tool::execute_effect`] on the effect route,
    /// and [`Tool::execute`] on the plain route.
    fn invoke<'a>(
        self,
        tool: &'a dyn Tool,
        input: serde_json::Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        if self.effect() {
            return tool.execute_effect(input, ctx);
        }
        let run = tool.execute(input, ctx);
        Box::pin(async move { run.await.map(Executed::new) })
    }

    /// The precondition, the undo intent and the entry digest of a request
    /// that the route passes to the tool.
    ///
    /// Only the effect route reads them (M6, issue #3061). It takes the
    /// precondition and the digest out of the request. The plain route
    /// never passes them to the tool. Only the adapter of an imported tool
    /// reads the entry digest.
    const fn guards(
        self,
        precondition: &mut Option<Precondition>,
        intent: Option<UndoIntent>,
        entry_digest: &mut Option<String>,
    ) -> (Option<Precondition>, Option<UndoIntent>, Option<String>) {
        if !self.effect() {
            return (None, None, None);
        }
        (precondition.take(), intent, entry_digest.take())
    }

    /// The refusal of a request that the route may not run, or `None`.
    /// `refuse` builds the outcome of a refusal text.
    ///
    /// The plain route refuses a precondition, an undo intent and an entry
    /// digest, which only the effect route reads. The effect route refuses
    /// an entry digest that it cannot check (issue #3061). Each refusal
    /// comes before the tool runs, so it is basis 1.
    fn checks(
        self,
        tool: &dyn Tool,
        request: &ToolCallRequest,
        refuse: impl FnOnce(&str) -> ToolOutcome,
    ) -> Option<Ended> {
        // A client-built request must pass the opt-in before any code acts
        // on its precondition or its intent.
        let refusal = if !self.effect() {
            call_request_refusal(request.precondition.as_ref(), request.undo_intent).or_else(|| {
                request
                    .entry_digest
                    .is_some()
                    .then_some(ENTRY_DIGEST_ON_PLAIN_CALL)
            })
        } else if request.rev.is_none() {
            Some(EFFECT_NOT_OPTED_IN)
        } else {
            effect_request_refusal(
                request.precondition.as_ref(),
                request.undo_intent,
                tool.captures(),
                tool.uses_workspace(),
            )
            .or_else(|| {
                entry_digest_refusal(request.entry_digest.as_deref(), imported(tool).is_some())
            })
        };
        refusal.map(|text| Ended::refused(refuse(text)))
    }
}

/// The answer of a reconcile after the checks of the harness (issue
/// #3042).
///
/// A compensable call, which has `against`, goes through the `IfPresent`
/// rule (V19). Each other call keeps the phase 2 contract, and its token
/// goes.
fn checked_answer(reconciled: Reconciled, against: Option<Against<'_>>) -> Checked {
    match (reconciled, against) {
        (reconciled, Some(against)) => check_reconciled(reconciled, against),
        (Reconciled::Landed { output, .. }, None) => Checked::Landed { output, undo: None },
        (Reconciled::NotLanded { .. }, None) => Checked::NotLanded,
        (Reconciled::Unknowable { reason }, None) => Checked::Unknowable { reason },
    }
}

/// The parts of an [`Executed`] that the effect route reads after the call
/// (issue #3037).
struct EffectExtras {
    /// The undo token that the tool returned.
    undo: Option<Box<UndoToken>>,
    /// The precondition that the tool echoed.
    echo: Option<Precondition>,
    /// The remote copy that the token of the tool named, kept after the
    /// token goes (issue #3047).
    minted: Option<RemoteCopy>,
    /// The residues that the tool reports. They stay after a compensation.
    residue: Vec<Residue>,
    /// The irreversible effects that the tool reports.
    irreversible: Vec<IrreversibleEffect>,
}

/// What the effect route sent, and what a kept token must match.
struct Expect<'a> {
    /// The precondition that the harness sent.
    sent: Option<&'a Precondition>,
    /// The undo intent of the request.
    intent: Option<UndoIntent>,
    /// Whether the tool compensates.
    compensates: bool,
    /// The fence that the tool declares.
    declared: Fence,
    /// The forward key of the call.
    key: &'a str,
}

/// The clock of an effect and the undo window of its worker (issue
/// #3033).
#[derive(Debug, Clone, Copy)]
struct Window {
    /// The clock of the activity.
    now: Timestamp,
    /// The undo window.
    width: Duration,
}

impl EffectExtras {
    /// The extras of `executed`.
    fn of(executed: Executed) -> Self {
        let minted = executed.undo.as_deref().and_then(token_copy);
        Self {
            undo: executed.undo,
            echo: executed.precondition_echo,
            minted,
            residue: executed.residue,
            irreversible: executed.irreversible,
        }
    }

    /// The same extras with no undo token.
    fn without_undo(self) -> Self {
        Self { undo: None, ..self }
    }

    /// Apply the extras to `outcome` of a call that sent `sent`.
    ///
    /// A missing or different echo records [`Violation::PreconditionEcho`].
    /// The write may then have run unguarded, so the token goes, and the
    /// outcome keeps the live class: the bound. A token stays only for a
    /// request with the intent [`UndoIntent::Token`] and a tool that
    /// `compensates`. The result cap may still drop it, which fails closed.
    ///
    /// A kept token passes the checks of a reconcile token: a known
    /// version, the forward key `expect.key` and a valid target. A remote
    /// fence that it claims must equal the fence that the sent precondition
    /// proves for the declared fence of the tool. Else the token goes, with
    /// [`Violation::TokenRefused`]. So no token that can never compensate
    /// keeps a unit open, and no claim skips a readback.
    ///
    /// A kept token takes the bound of `window` (issues #3033 and #3047).
    /// A window of zero drops it. A token whose remote copy outlives its
    /// bound is dropped, with [`Violation::LateExpiry`].
    ///
    /// The residue and the irreversible effects that the tool reports go
    /// onto the outcome first (review fix of issue #3052). The tool ran, so
    /// they hold for each outcome, a refused token or echo included.
    fn apply(mut self, outcome: &mut ToolOutcome, expect: &Expect<'_>, window: Window) {
        outcome.residue = std::mem::take(&mut self.residue);
        outcome.irreversible = std::mem::take(&mut self.irreversible);
        if !echo_holds(expect.sent, self.echo.as_ref()) {
            outcome.violations.push(Violation::PreconditionEcho);
            return;
        }
        let Some(token) = self
            .undo
            .filter(|_| expect.intent == Some(UndoIntent::Token) && expect.compensates)
        else {
            return;
        };
        let proved = crate::reversibility::sent_fence(expect.sent, expect.key, expect.declared);
        let claimed = token.fence();
        let fence_holds = !crate::reversibility::kernel::remote_fence(claimed) || claimed == proved;
        if !(crate::reversibility::token_holds(&token, expect.key) && fence_holds) {
            outcome.violations.push(Violation::TokenRefused);
            return;
        }
        match clamp_token(*token, window.now, window.width) {
            Ok(token) => outcome.undo = Some(Box::new(token)),
            Err(Dropped::LateCopy) => outcome.violations.push(Violation::LateExpiry),
            Err(Dropped::NoWindow) => {}
        }
    }
}

/// How one resolved call ended (issue #3017).
///
/// The tool-call activity reads the kind of an opted-in call from `path`.
struct Ended {
    /// The outcome that the model reads.
    outcome: ToolOutcome,
    /// The arm that ended the call.
    path: CallPath,
    /// The attempt of the call. Only an unknown outcome records it.
    attempt: u32,
    /// The call ended on a fault path: the timeout P1, the failed save P2
    /// or the refused re-run P3. Its kind is recorded in every mode (M9).
    fault: bool,
    /// Whether the harness trusts that a refusal of the tool changed
    /// nothing: basis 4. Only the `ToolRefused` path reads it. An imported
    /// tool gets it only from an operator entry or a refusal before the
    /// send (issue #3060).
    refusal_trusted: bool,
    /// The remote copy that the token of the tool named, on the effect
    /// route (issue #3047). The harness deletes it when the outcome keeps
    /// no token that names it.
    minted: Option<RemoteCopy>,
}

impl Ended {
    /// A refusal of the harness before dispatch: basis 1.
    const fn refused(outcome: ToolOutcome) -> Self {
        Self {
            outcome,
            path: CallPath::Refused,
            attempt: FIRST_ATTEMPT,
            fault: false,
            refusal_trusted: true,
            minted: None,
        }
    }

    /// A refused re-run at `attempt`: the fault path P3 (issue #3020).
    const fn rerun(outcome: ToolOutcome, attempt: u32) -> Self {
        Self {
            outcome,
            path: CallPath::Rerun,
            attempt,
            fault: true,
            refusal_trusted: true,
            minted: None,
        }
    }
}

/// How a call whose tool returned an error ended (issue #3060).
struct Failure {
    /// The outcome that the model reads.
    outcome: ToolOutcome,
    /// `ToolError`, `ToolRefused`, or `Rerun` for an imported refusal after
    /// an earlier start.
    path: CallPath,
    /// Whether the harness trusts that a refusal changed nothing: basis 4.
    refusal_trusted: bool,
    /// The call ended on the fault path P3, the refused re-run.
    fault: bool,
}

/// The path of a call whose tool returned `err`, which asks for no
/// authorization.
fn error_path(err: &AgentError) -> CallPath {
    if err.kind() == ErrorKind::Refused {
        CallPath::ToolRefused
    } else {
        CallPath::ToolError
    }
}

/// How a call whose tool returned a result ended (issues #3017 and #3019).
struct Kept {
    /// The outcome that the model reads.
    outcome: ToolOutcome,
    /// `Succeeded`, or `Discarded` when the workspace change was dropped.
    path: CallPath,
    /// The save failed after the tool ran: the fault path P2.
    unsaved: bool,
}

impl Kept {
    /// A result whose workspace change, if any, was saved.
    const fn new(outcome: ToolOutcome) -> Self {
        Self {
            outcome,
            path: CallPath::Succeeded,
            unsaved: false,
        }
    }
}

/// The answer of a workspace save (issues #2274 and #3019).
enum Saved {
    /// The new head, or `None` when the call changed nothing.
    Head(Option<WorkspaceRef>),
    /// A cap, or a later reset that cleared the scope. The model reads it.
    Refused(String),
    /// A retryable store failure or a slow store, as an activity failure
    /// payload. Only a confined call returns it, so its activity runs again.
    Failed(String),
}

/// The content of a call whose save failed (issue #3019): [`NOT_SAVED_NOTE`],
/// a line break, then the output `text`.
///
/// The note leads, so a later cut of the content keeps it. The output keeps
/// the room that is left under the result cap. A cap too small for the note
/// keeps only the cut note.
fn not_saved(text: String, cap: u64) -> String {
    let max = max_tool_result_bytes(cap);
    let room = max.saturating_sub(NOT_SAVED_NOTE.len() + 1);
    if room <= TRUNCATED.len() {
        return cut_bytes(NOT_SAVED_NOTE.to_owned(), max);
    }
    format!("{NOT_SAVED_NOTE}\n{}", cut_bytes(text, room))
}

/// The text of a refused workspace change on a read-only run (issue #2692).
const READ_ONLY_WORKSPACE_REFUSAL: &str =
    "this run cannot change the workspace; the change was not saved";

/// Whether the tool call changed the workspace that it loaded.
fn changed_workspace(handle: Option<&WorkspaceHandle>) -> bool {
    handle.is_some_and(|handle| handle.snapshot().is_dirty())
}

fn workspace_timeout() -> String {
    ActivityFailure::retryable(
        WORKSPACE_TIMEOUT,
        "the workspace store did not answer within the tool time budget",
    )
    .into_error_payload()
}

pub(crate) fn model_failure(err: &AgentError) -> String {
    let kind = format!("{:?}", err.kind());
    let message = err.to_string();
    let failure = if err.kind().is_retryable() {
        ActivityFailure::retryable(kind, message)
    } else {
        ActivityFailure::non_retryable(kind, message)
    };
    failure.into_error_payload()
}

/// The most bytes of tool output one result keeps under `cap`.
///
/// JSON escapes one byte into at most six (`\u0000`). A sixth of the cap,
/// less the outcome envelope, therefore always fits. A cap of zero is no cap,
/// so the whole output stays.
#[must_use]
pub fn max_tool_result_bytes(cap: u64) -> usize {
    share_of(cap, 6)
}

/// The most bytes of error text one result keeps under `cap`.
///
/// The text is escaped twice, so a byte can grow to twelve.
fn max_error_bytes(cap: u64) -> usize {
    share_of(cap, 12)
}

/// The share of `cap` for one result: (`cap` - envelope) / `divisor`. A cap
/// of zero is no cap, as in the engine.
fn share_of(cap: u64, divisor: u64) -> usize {
    if cap == 0 {
        return usize::MAX;
    }
    usize::try_from(cap.saturating_sub(OUTCOME_ENVELOPE_BYTES) / divisor).unwrap_or(usize::MAX)
}

/// Cut `text` so that its recorded outcome fits the result cap.
fn fit_result(text: String, cap: u64) -> String {
    cut_bytes(text, max_tool_result_bytes(cap))
}

/// Fit an outcome that carries its live class or its kind under `cap`
/// (issues #3000 and #3017).
///
/// The share of [`max_tool_result_bytes`] reserves only the envelope of an
/// outcome with no class and no kind. So an outcome that fits keeps its
/// bytes. Otherwise the content is cut by the excess until the outcome fits.
/// Without this cut the engine rejects the result, and `Shadow` changes the
/// run.
///
/// A cap too small for the class drops the class first. The outcome then
/// counts as unclassified, which is the stricter reading. The kind still
/// tells the workflow whether the call acted. A cap too small for the kind
/// also drops the kind and its facts. The workflow then maps the missing
/// kind by `is_error`, which is the stricter reading (K3). The outcome
/// fits, because its content fit before the class and the kind were added.
///
/// An undo token takes at most the share of one result (issue #3035). A
/// larger token is dropped at once, and a cap too small for the token drops
/// it before the class. A dropped token fails closed: the call has no
/// undo, and the caller counts the missing token.
///
/// A reported violation is never dropped (issue #3037). Each entry is a
/// fixed value of a few bytes, and a dropped entry would hide a breach.
///
/// A report of residues and irreversible effects keeps a compact form
/// before any token, class or kind goes (review fix of issue #3052). The
/// fold reads the floor of the report on the class. Only a cap too small
/// for the kind also drops the compact form.
fn fit_recorded(outcome: &mut ToolOutcome, cap: u64) {
    if cap == 0
        || (outcome.class.is_none()
            && outcome.kind.is_none()
            && outcome.undo.is_none()
            && outcome.residue.is_empty()
            && outcome.irreversible.is_empty()
            && outcome.violations.is_empty())
    {
        return;
    }
    let share = u64::try_from(max_tool_result_bytes(cap)).unwrap_or(u64::MAX);
    if outcome
        .undo
        .as_ref()
        .is_some_and(|undo| crate::bounds::json_len(undo) > share)
    {
        outcome.undo = None;
    }
    // A report holds a code of the tool, so its length has no bound. A
    // report over one share keeps one entry of each list, with no code.
    let report =
        crate::bounds::json_len(&outcome.residue) + crate::bounds::json_len(&outcome.irreversible);
    if report > share {
        compact_report(outcome);
    }
    loop {
        let excess = crate::bounds::json_len(outcome).saturating_sub(cap);
        if excess == 0 {
            return;
        }
        if outcome.content.len() <= TRUNCATED.len() {
            if compact_report(outcome) {
                continue;
            }
            if outcome.undo.take().is_some() {
                continue;
            }
            if outcome.class.take().is_some() {
                continue;
            }
            if outcome.kind.take().is_some() {
                outcome.unknown = None;
                continue;
            }
            if !(outcome.residue.is_empty() && outcome.irreversible.is_empty()) {
                outcome.residue.clear();
                outcome.irreversible.clear();
                continue;
            }
            return;
        }
        // Each cut byte removes at least one encoded byte, so each pass
        // shortens the content.
        let keep = outcome
            .content
            .len()
            .saturating_sub(usize::try_from(excess).unwrap_or(usize::MAX));
        outcome.content = cut_bytes(std::mem::take(&mut outcome.content), keep);
    }
}

/// Cut the report of `outcome` to its compact form (review fix of issue
/// #3052). Returns whether the report changed.
///
/// Each list that holds an entry keeps its first entry, with an empty code.
/// The compact form is a few bytes. It keeps the floor that the report sets
/// on the class, which the workflow fold reads after an accepted class.
fn compact_report(outcome: &mut ToolOutcome) -> bool {
    let residue: Vec<Residue> = outcome
        .residue
        .first()
        .map(bare_residue)
        .into_iter()
        .collect();
    let irreversible: Vec<IrreversibleEffect> = outcome
        .irreversible
        .first()
        .map(bare_effect)
        .into_iter()
        .collect();
    let changed = residue != outcome.residue || irreversible != outcome.irreversible;
    outcome.residue = residue;
    outcome.irreversible = irreversible;
    changed
}

/// The residue `residue` with an empty code.
fn bare_residue(residue: &Residue) -> Residue {
    let code = String::new();
    match residue {
        Residue::Observation { .. } => Residue::Observation { code },
        Residue::Interleaving { .. } => Residue::Interleaving { code },
        Residue::Capture { .. } => Residue::Capture { code },
        Residue::Capability { .. } => Residue::Capability { code },
        Residue::SideChannel { .. } => Residue::SideChannel { code },
        Residue::Unknown => Residue::Unknown,
    }
}

/// The irreversible effect `effect` with an empty code.
const fn bare_effect(effect: &IrreversibleEffect) -> IrreversibleEffect {
    match effect {
        IrreversibleEffect::Delivered { .. } => IrreversibleEffect::Delivered {
            code: String::new(),
        },
        IrreversibleEffect::Unknown => IrreversibleEffect::Unknown,
    }
}

/// The error of an authorization request whose outcome passes the result
/// cap (issue #2954).
const AUTHORIZATION_TOO_LARGE: &str =
    "the authorization request does not fit the tool result cap; shorten its connect URL or reason";

/// Cut `text` to at most `max` bytes on a char boundary, and mark the cut.
pub(crate) fn cut_bytes(text: String, max: usize) -> String {
    if text.len() <= max {
        return text;
    }
    let mut end = max.saturating_sub(TRUNCATED.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{TRUNCATED}", &text[..end])
}

/// The most bytes that one decision reason keeps when a turn exceeds the cap.
///
/// A policy writes a reason as free text. 256 bytes still tell the reviewer or
/// the model why. A turn with many calls then stays small.
pub(crate) const REASON_CUT_BYTES: usize = 256;

/// The cost of one call of `client`, as the cost ledger records it.
///
/// A cost that the ledger refuses is `None`, so the call is unpriced. The
/// turn and the ledger row read this one function, so they agree.
pub(crate) fn priced(client: &dyn AgentModel, usage: &TokenUsage) -> Option<u64> {
    use autumn_harvest::llm_ledger::LlmCall;

    client.cost_usd_micros(usage).filter(|&cost| {
        let check = LlmCall::new(UNKNOWN_MODEL_ID, 0, 0)
            .with_cost_usd_micros(cost)
            .validate();
        if let Err(err) = &check {
            tracing::warn!(
                error = %err,
                "the agent cost ledger refused the cost; recording the turn as unpriced"
            );
        }
        check.is_ok()
    })
}

/// Make `turn` fit the result cap, or replace it with a typed outcome.
///
/// A turn that exceeds the cap would fail the activity with a `PayloadTooLarge`
/// that is not retryable, after the model call was paid for. So the decision
/// reasons are cut first, because a policy writes them as free text. A turn
/// that still does not fit becomes [`ModelTurn::into_oversized`]. The loop
/// then ends the run under [`AgentStop::ReplyTooLarge`](crate::AgentStop). A
/// cap of zero is no cap.
///
/// The activity does not fail, so no failed-workflow alert fires. A warning
/// with the sizes marks the drop. It holds no text of the reply.
pub(crate) fn fit_turn(mut turn: ModelTurn, cap: u64) -> ModelTurn {
    if !exceeds_bytes(&turn, cap) {
        return turn;
    }
    for decision in &mut turn.decisions {
        if let ToolDecision::Deny { reason } | ToolDecision::RequireApproval { reason } = decision {
            *reason = cut_bytes(std::mem::take(reason), REASON_CUT_BYTES);
        }
    }
    let size = json_len(&turn);
    if size > cap {
        tracing::warn!(
            observed_bytes = size,
            cap_bytes = cap,
            "the model reply exceeds the result cap; the run ends as reply_too_large"
        );
        return turn.into_oversized();
    }
    turn
}

/// Cut `text` to `limit` characters and mark the cut.
pub(crate) fn truncate(text: &str, limit: usize) -> String {
    truncate_flagged(text, limit).0
}

/// Cut `text` to `limit` characters and mark the cut. The flag is `true`
/// when the cut drops a character (issue #2481).
pub(crate) fn truncate_flagged(text: &str, limit: usize) -> (String, bool) {
    match text.char_indices().nth(limit) {
        None => (text.to_owned(), false),
        Some((end, _)) => (format!("{}{TRUNCATED}", &text[..end]), true),
    }
}

mod admission;
mod compensate;
mod discard;

pub(crate) use compensate::{Attempt, Caller};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bounds::json_len;
    use crate::error::ErrorKind;
    use crate::reversibility::{
        Basis, OUTCOME_UNKNOWN, OutcomeKind, Reversibility, UnknownCause, UnknownOutcome,
    };

    #[test]
    fn retryable_kinds_are_marked_retryable() {
        for (kind, retryable) in [
            (ErrorKind::RateLimited, true),
            (ErrorKind::Transport, true),
            (ErrorKind::Unavailable, true),
            (ErrorKind::Authentication, false),
            (ErrorKind::Provider, false),
            (ErrorKind::Config, false),
            (ErrorKind::Decode, false),
            (ErrorKind::Budget, false),
        ] {
            let payload = model_failure(&AgentError::new(kind, "boom"));
            let failure = autumn_harvest::failure::parse_typed_payload(&payload).unwrap();
            assert_eq!(failure.non_retryable, !retryable, "{kind:?}");
            assert!(failure.message.contains("boom"));
        }
    }

    #[test]
    fn a_result_of_any_content_fits_the_result_cap() {
        let cap = DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
        let max = max_tool_result_bytes(cap);
        for unit in ["x", "\u{0}", "é", "\""] {
            for len in [max - 1, max, max + 1, 2 * max] {
                let text: String = unit.repeat(len).chars().take(len).collect();
                let outcome = ToolOutcome::ok(fit_result(text, cap));
                assert!(json_len(&outcome) <= cap, "{unit:?} {len}");
            }
        }
        assert_eq!(fit_result("short".into(), cap), "short");
        assert!(fit_result("x".repeat(100), 300).ends_with(TRUNCATED));
    }

    /// An opted-in outcome also carries its class. The class must not push
    /// a fitted outcome over the cap, or the engine rejects the result and
    /// `Shadow` changes the run (issue #3000).
    #[test]
    fn a_classified_outcome_fits_the_result_cap() {
        let mut class = CallClass::new(
            ToolEffect::ReadOnly,
            Reversibility::Irreversible,
            Basis::HarnessVerified,
        );
        class.declared = Some(Reversibility::Residue);
        for cap in [512, 4096, DEFAULT_MAX_ACTIVITY_RESULT_BYTES] {
            let max = max_tool_result_bytes(cap);
            for unit in ["x", "\u{0}", "é", "\""] {
                for len in [max - 1, max, max + 1, 2 * max] {
                    let text: String = unit.repeat(len).chars().take(len).collect();
                    let mut outcome = ToolOutcome::ok(fit_result(text, cap));
                    outcome.class = Some(class.clone());
                    fit_recorded(&mut outcome, cap);
                    assert!(json_len(&outcome) <= cap, "{cap} {unit:?} {len}");
                    assert_eq!(outcome.class.as_ref(), Some(&class), "{cap} {unit:?}");
                }
            }
        }
        // An outcome that fits keeps its content.
        let mut short = ToolOutcome::ok("short".to_owned());
        short.class = Some(class.clone());
        let before = short.clone();
        fit_recorded(&mut short, 512);
        assert_eq!(short, before);
        // A cap too small for the class drops it. The outcome then counts as
        // unclassified, which is the stricter reading.
        let mut tiny = ToolOutcome::ok("x".repeat(40));
        tiny.class = Some(class);
        fit_recorded(&mut tiny, 96);
        assert!(json_len(&tiny) <= 96);
        assert_eq!(tiny.class, None);
    }

    /// The widest kinds of an opted-in outcome: an authorization wait, and
    /// an unknown outcome with the longest cause and attempt.
    fn widest_kinds() -> [(OutcomeKind, Option<UnknownOutcome>); 2] {
        [
            (OutcomeKind::AwaitingAuthorization, None),
            (
                OutcomeKind::Unknown,
                Some(UnknownOutcome {
                    cause: UnknownCause::Interrupted,
                    reconcilable: false,
                    attempt: u32::MAX,
                }),
            ),
        ]
    }

    /// The kind and its facts must not push a fitted outcome over the cap
    /// either (issue #3017). Escape-heavy content makes the cut largest.
    #[test]
    fn a_kinded_outcome_fits_the_result_cap() {
        let mut class = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::CapabilityDerived,
        );
        class.declared = Some(Reversibility::Residue);
        for (kind, facts) in widest_kinds() {
            for cap in [512, 1024, 4096, DEFAULT_MAX_ACTIVITY_RESULT_BYTES] {
                let max = max_tool_result_bytes(cap);
                for unit in ["x", "\u{0}", "\u{1f}", "é", "\"", "\\"] {
                    for len in [max - 1, max, max + 1, 2 * max] {
                        let text: String = unit.repeat(len).chars().take(len).collect();
                        let mut outcome = ToolOutcome::ok(fit_result(text, cap));
                        outcome.class = Some(class.clone());
                        outcome.kind = Some(kind);
                        outcome.unknown = facts;
                        fit_recorded(&mut outcome, cap);
                        assert!(json_len(&outcome) <= cap, "{cap} {unit:?} {len}");
                        assert_eq!(outcome.class.as_ref(), Some(&class), "{cap} {unit:?}");
                        assert_eq!(outcome.kind, Some(kind), "{cap} {unit:?}");
                        assert_eq!(outcome.unknown, facts, "{cap} {unit:?}");
                    }
                }
            }
            // A kind with no class fits the same way.
            let mut bare = ToolOutcome::error(&"\"".repeat(400));
            bare.kind = Some(kind);
            bare.unknown = facts;
            fit_recorded(&mut bare, 512);
            assert!(json_len(&bare) <= 512);
            assert_eq!(bare.kind, Some(kind));
            // A cap with room for the kind only drops the class first.
            let mut squeezed = ToolOutcome::ok("x".repeat(40));
            squeezed.class = Some(class.clone());
            squeezed.kind = Some(kind);
            squeezed.unknown = facts;
            fit_recorded(&mut squeezed, 170);
            assert!(json_len(&squeezed) <= 170, "{}", json_len(&squeezed));
            assert_eq!(squeezed.class, None);
            assert_eq!((squeezed.kind, squeezed.unknown), (Some(kind), facts));
            // A cap too small for the kind drops it with its facts. The
            // workflow then maps the missing kind by `is_error`.
            let mut tiny = ToolOutcome::ok("x".repeat(40));
            tiny.class = Some(class.clone());
            tiny.kind = Some(kind);
            tiny.unknown = facts;
            fit_recorded(&mut tiny, 64);
            assert!(json_len(&tiny) <= 64, "{}", json_len(&tiny));
            assert_eq!((tiny.class, tiny.kind, tiny.unknown), (None, None, None));
        }
    }

    /// A token whose post-version holds `n` copies of `unit`.
    fn token_of(unit: &str, n: usize) -> crate::reversibility::UndoToken {
        use crate::reversibility::{Fence, Inverse, TargetRef, UndoToken};

        UndoToken::new(
            "ah1f-0000000000000000000000000000000000000000000000000000000000000000",
            TargetRef::new(unit.repeat(8)).expect("a short ref"),
            Inverse::Restore,
        )
        .with_post_version(unit.repeat(n))
        .with_fence(Fence::VersionCas)
    }

    /// An undo token must not push a fitted outcome over the cap (issue
    /// #3035). A token that fits its share stays with the class and the
    /// kind. A larger token, or one with no room left, is dropped, so the
    /// call has no undo and the run goes on. Escape-heavy text makes each
    /// part largest.
    #[test]
    fn an_outcome_with_an_undo_fits_the_result_cap() {
        let mut class = CallClass::new(
            ToolEffect::External,
            Reversibility::Residue,
            Basis::Declared,
        );
        class.declared = Some(Reversibility::Clean);
        for (kind, facts) in widest_kinds() {
            for cap in [512, 1024, 4096, DEFAULT_MAX_ACTIVITY_RESULT_BYTES] {
                let max = max_tool_result_bytes(cap);
                for unit in ["x", "\u{0}", "\u{1f}", "é", "\"", "\\"] {
                    for len in [max - 1, max, max + 1, 2 * max] {
                        for n in [0, 4, max / 8, max, 4 * max] {
                            let text: String = unit.repeat(len).chars().take(len).collect();
                            let mut outcome = ToolOutcome::ok(fit_result(text, cap));
                            outcome.class = Some(class.clone());
                            outcome.kind = Some(kind);
                            outcome.unknown = facts;
                            let token = token_of(unit, n);
                            let share = u64::try_from(max).unwrap_or(u64::MAX);
                            let small = json_len(&token) <= share;
                            outcome.undo = Some(Box::new(token.clone()));
                            fit_recorded(&mut outcome, cap);
                            let at = format!("{cap} {unit:?} {len} {n}");
                            assert!(json_len(&outcome) <= cap, "{at}");
                            if small {
                                assert_eq!(outcome.undo.as_deref(), Some(&token), "{at}");
                            } else {
                                assert_eq!(outcome.undo, None, "{at}");
                            }
                            assert_eq!(outcome.class.as_ref(), Some(&class), "{at}");
                            assert_eq!(outcome.kind, Some(kind), "{at}");
                        }
                    }
                }
            }
        }
        // A cap with no room for the token drops it before the class.
        let mut tiny = ToolOutcome::ok("x".repeat(40));
        tiny.class = Some(class);
        tiny.undo = Some(Box::new(token_of("x", 0)));
        fit_recorded(&mut tiny, 160);
        assert!(json_len(&tiny) <= 160, "{}", json_len(&tiny));
        assert_eq!(tiny.undo, None);
        // A token alone, with no class and no kind, is fitted too.
        let mut bare = ToolOutcome::ok("x".repeat(400));
        bare.undo = Some(Box::new(token_of("\"", 2_000)));
        fit_recorded(&mut bare, 512);
        assert!(json_len(&bare) <= 512);
        assert_eq!(bare.undo, None);
    }

    /// The residue and the irreversible effects that a tool reports must not
    /// push a fitted outcome over the cap (review fix of issue #3052). A
    /// report that fits one result share stays. A larger one keeps one
    /// entry of each list, with an empty code. So the fold still reads the
    /// floor that the report sets on the class.
    #[test]
    fn an_outcome_with_a_report_fits_the_result_cap() {
        use crate::reversibility::{IrreversibleEffect, Residue};

        let class = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        for cap in [512, 1024, 4096, DEFAULT_MAX_ACTIVITY_RESULT_BYTES] {
            let max = max_tool_result_bytes(cap);
            for unit in ["x", "\u{0}", "\"", "\\"] {
                for n in [0, 4, max / 8, max, 4 * max] {
                    let mut outcome = ToolOutcome::ok(fit_result(unit.repeat(max), cap));
                    outcome.class = Some(class.clone());
                    outcome.kind = Some(OutcomeKind::Effect);
                    let residue = vec![Residue::Observation {
                        code: unit.repeat(n),
                    }];
                    let delivered = vec![IrreversibleEffect::Delivered {
                        code: unit.repeat(n),
                    }];
                    let share = u64::try_from(max).unwrap_or(u64::MAX);
                    let small = json_len(&residue) + json_len(&delivered) <= share;
                    outcome.residue.clone_from(&residue);
                    outcome.irreversible.clone_from(&delivered);
                    fit_recorded(&mut outcome, cap);
                    let at = format!("{cap} {unit:?} {n}");
                    assert!(json_len(&outcome) <= cap, "{at}: {}", json_len(&outcome));
                    if small {
                        assert_eq!(outcome.residue, residue, "{at}");
                        assert_eq!(outcome.irreversible, delivered, "{at}");
                    } else {
                        let code = String::new();
                        let bare = vec![Residue::Observation { code: code.clone() }];
                        assert_eq!(outcome.residue, bare, "{at}");
                        let bare = vec![IrreversibleEffect::Delivered { code }];
                        assert_eq!(outcome.irreversible, bare, "{at}");
                    }
                    assert_eq!(outcome.class.as_ref(), Some(&class), "{at}");
                    assert_eq!(outcome.kind, Some(OutcomeKind::Effect), "{at}");
                }
            }
        }
        // A long list keeps its first entry only.
        let mut outcome = ToolOutcome::ok("done");
        outcome.kind = Some(OutcomeKind::Effect);
        for code in ["a", "b", "c"] {
            outcome.residue.push(Residue::SideChannel {
                code: code.repeat(400),
            });
        }
        fit_recorded(&mut outcome, 1024);
        let bare = vec![Residue::SideChannel {
            code: String::new(),
        }];
        assert_eq!(outcome.residue, bare);
        assert_eq!(outcome.irreversible, Vec::new());
    }

    /// A tool token counts only after the checks of a reconcile token: a
    /// known version, the forward key and a valid target. A remote fence
    /// claim must equal the fence that the sent precondition proves. Any
    /// other token goes, with a violation, so it never keeps a unit open.
    #[test]
    fn a_tool_token_counts_only_after_the_checks_of_a_reconcile_token() {
        use crate::reversibility::kernel::KeyPurpose;
        use crate::reversibility::{
            Fence, Inverse, Precondition, TargetRef, UndoIntent, UndoToken, Violation, effect_key,
        };
        let key = effect_key(KeyPurpose::Forward, "run-1", 1, "c1");
        let target = || TargetRef::new("x").expect("a short ref");
        let good = || UndoToken::new(key.clone(), target(), Inverse::Restore);
        let unsupported = {
            let mut raw = serde_json::to_value(good()).expect("encodes");
            raw["v"] = serde_json::json!(99);
            serde_json::from_value::<UndoToken>(raw).expect("decodes")
        };
        let cas = Precondition::IfMatch {
            version: "3".to_owned(),
        };
        let at_key = Precondition::IfAbsent { name: key.clone() };
        let cases = [
            (good(), None, Fence::None, true),
            (
                UndoToken::new("wrong-key", target(), Inverse::Restore),
                None,
                Fence::None,
                false,
            ),
            (unsupported, None, Fence::None, false),
            (
                good().with_fence(Fence::VersionCas),
                Some(cas.clone()),
                Fence::VersionCas,
                true,
            ),
            (
                good().with_fence(Fence::VersionCas),
                None,
                Fence::VersionCas,
                false,
            ),
            (
                good().with_fence(Fence::VersionCas),
                Some(cas.clone()),
                Fence::None,
                false,
            ),
            (
                good().with_fence(Fence::KeyedCreate),
                Some(cas),
                Fence::KeyedCreate,
                false,
            ),
            (
                good().with_fence(Fence::KeyedCreate),
                Some(at_key),
                Fence::KeyedCreate,
                true,
            ),
        ];
        let window = Window {
            now: Timestamp::now(),
            width: Duration::from_secs(3_600),
        };
        for (at, (token, sent, declared, kept)) in cases.into_iter().enumerate() {
            let extras = EffectExtras {
                undo: Some(Box::new(token)),
                echo: sent.clone(),
                minted: None,
                residue: Vec::new(),
                irreversible: Vec::new(),
            };
            let mut outcome = ToolOutcome::ok("done");
            let expect = Expect {
                sent: sent.as_ref(),
                intent: Some(UndoIntent::Token),
                compensates: true,
                declared,
                key: &key,
            };
            extras.apply(&mut outcome, &expect, window);
            assert_eq!(outcome.undo.is_some(), kept, "case {at}");
            let violations = if kept {
                Vec::new()
            } else {
                vec![Violation::TokenRefused]
            };
            assert_eq!(outcome.violations, violations, "case {at}");
        }
    }

    /// Issue #3037, lesson (a) of the phase 3 brief. A reported violation
    /// fits the result cap with escape-heavy content, also at small caps.
    /// The cut never drops it, so a breach is never hidden.
    #[test]
    fn an_outcome_with_a_violation_fits_the_result_cap() {
        use crate::reversibility::Violation;
        let class = CallClass::new(ToolEffect::Write, Reversibility::Residue, Basis::Declared);
        for cap in [192, 512, 1024, 4096, DEFAULT_MAX_ACTIVITY_RESULT_BYTES] {
            let max = max_tool_result_bytes(cap);
            for unit in ["x", "\u{0}", "\u{1f}", "é", "\"", "\\"] {
                for len in [0, max - 1, max, max + 1, 2 * max] {
                    for classed in [false, true] {
                        let text: String = unit.repeat(len).chars().take(len).collect();
                        let mut outcome = ToolOutcome::ok(fit_result(text, cap));
                        outcome.class = classed.then(|| class.clone());
                        outcome.kind = Some(OutcomeKind::Effect);
                        outcome.violations.push(Violation::PreconditionEcho);
                        outcome.undo = Some(Box::new(token_of(unit, max)));
                        fit_recorded(&mut outcome, cap);
                        let at = format!("{cap} {unit:?} {len} {classed}");
                        assert!(json_len(&outcome) <= cap, "{at} {}", json_len(&outcome));
                        assert_eq!(outcome.violations, [Violation::PreconditionEcho], "{at}");
                    }
                }
            }
        }
        // An outcome whose only recorded field is the violation is fitted.
        let mut bare = ToolOutcome::ok("\"".repeat(400));
        bare.violations.push(Violation::PreconditionEcho);
        fit_recorded(&mut bare, 192);
        assert!(json_len(&bare) <= 192, "{}", json_len(&bare));
        assert_eq!(bare.violations, [Violation::PreconditionEcho]);
    }

    #[test]
    fn a_zero_result_cap_is_no_cap() {
        // The engine reads a result cap of zero as no cap.
        assert_eq!(max_tool_result_bytes(0), usize::MAX);
        let text = "x".repeat(10_000);
        assert_eq!(fit_result(text.clone(), 0), text);
    }

    /// The harness allows a ceiling of `Off`, `Shadow` or `Enforce` (issues
    /// #2997 and #3031). It refuses `Unknown`.
    #[test]
    fn the_harness_allows_each_ceiling_but_unknown() {
        let harness = || AgentHarness::new(Arc::new(NoModel));
        assert_eq!(harness().rev_ceiling(), RevMode::Off, "the default");
        for allowed in [RevMode::Off, RevMode::Shadow, RevMode::Enforce] {
            let set = harness().reversibility_ceiling(allowed).unwrap();
            assert_eq!(set.rev_ceiling(), allowed);
        }
        let lowered = harness()
            .reversibility_ceiling(RevMode::Enforce)
            .and_then(|harness| harness.reversibility_ceiling(RevMode::Shadow))
            .unwrap();
        assert_eq!(lowered.rev_ceiling(), RevMode::Shadow);
        let refused = harness()
            .reversibility_ceiling(RevMode::Unknown)
            .unwrap_err();
        assert_eq!(refused, CeilingRefused::Unknown);
    }

    /// The tool-call activity copies the approval name of the request into
    /// the context of the tool (issue #3021). A request with none gives
    /// none.
    #[tokio::test]
    async fn the_tool_reads_the_approval_name_of_its_request() {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let tool = crate::tool::FnTool::with_context(
            "write",
            "Writes.",
            serde_json::json!({}),
            move |_, ctx: ToolContext| {
                record.lock().unwrap().push(ctx.approval);
                async { Ok(serde_json::json!(1)) }
            },
        )
        .shared();
        let harness = AgentHarness::new(Arc::new(NoModel)).tool(tool);
        let request = |approval: Option<&str>| {
            let mut value = serde_json::json!({
                "run_id": "run-1",
                "step": 0,
                "call": {"id": "c1", "name": "write", "arguments": {}},
            });
            if let Some(name) = approval {
                value["approval"] = serde_json::json!(name);
            }
            serde_json::from_value::<ToolCallRequest>(value).unwrap()
        };
        for approval in [Some("tool_approval:0:0:c1"), None] {
            let outcome = harness.tool_call(request(approval)).await.unwrap();
            assert!(!outcome.is_error, "{outcome:?}");
        }
        assert_eq!(
            *seen.lock().unwrap(),
            [Some("tool_approval:0:0:c1".to_owned()), None]
        );
    }

    #[test]
    fn a_zero_result_cap_keeps_a_whole_error() {
        let harness = AgentHarness::new(Arc::new(NoModel)).max_result_bytes(0);
        let message = "m".repeat(5_000);
        let outcome = harness.error_outcome(&message);
        assert!(outcome.is_error);
        assert!(!outcome.content.contains(TRUNCATED), "{}", outcome.content);
        assert!(outcome.content.contains(&message));
    }

    /// A turn with `content` and `decisions`, and fixed usage for checks.
    fn turn_of(content: Vec<ContentPart>, decisions: Vec<ToolDecision>) -> ModelTurn {
        ModelTurn {
            cost_usd_micros: None,
            content,
            stop: crate::message::StopReason::EndTurn,
            usage: TokenUsage::new(7, 3),
            decisions,
            cache_hit: false,
            labels: Vec::new(),
            releases: Vec::new(),
            oversized: false,
            interruptible: Vec::new(),
            classes: Vec::new(),
            waived: Vec::new(),
            captures: Vec::new(),
            compensates: Vec::new(),
            entry_digests: std::collections::BTreeMap::new(),
        }
    }

    fn call(id: &str) -> ContentPart {
        ContentPart::ToolCall {
            id: id.to_owned(),
            name: "t".to_owned(),
            arguments: serde_json::json!({}),
        }
    }

    fn deny(reason: &str) -> ToolDecision {
        ToolDecision::Deny {
            reason: reason.to_owned(),
        }
    }

    #[test]
    fn a_turn_that_fits_is_left_alone() {
        let turn = turn_of(vec![call("c")], vec![deny("no")]);
        assert_eq!(fit_turn(turn.clone(), 10_000), turn);
    }

    #[test]
    fn a_long_reason_under_a_roomy_cap_stays_whole() {
        let turn = turn_of(vec![call("a")], vec![deny(&"r".repeat(5_000))]);
        assert_eq!(fit_turn(turn.clone(), 1_000_000), turn);
    }

    #[test]
    fn an_error_of_any_content_fits_the_result_cap() {
        // A NUL grows to seven bytes: six in the error JSON, and one more for
        // the backslash when the outcome escapes the text again.
        let cap = DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
        let harness = AgentHarness::new(Arc::new(NoModel)).tool_output_limit(usize::MAX);
        for unit in ["\u{0}", "\"", "é"] {
            let message = unit.repeat(usize::try_from(cap).unwrap());
            let outcome = harness.error_outcome(&message);
            assert!(
                json_len(&outcome) <= cap,
                "{unit:?}: {}",
                json_len(&outcome)
            );
        }
    }

    #[test]
    fn a_zero_turn_cap_is_no_cap() {
        let turn = turn_of(vec![ContentPart::Text("y".repeat(10_000))], Vec::new());
        assert_eq!(fit_turn(turn.clone(), 0), turn);
    }

    #[test]
    fn long_reasons_are_cut_before_the_reply_is_dropped() {
        let approval = ToolDecision::RequireApproval {
            reason: "q".repeat(50_000),
        };
        let turn = turn_of(
            vec![call("a"), call("b")],
            vec![deny(&"r".repeat(50_000)), approval],
        );
        let fitted = fit_turn(turn.clone(), 4_096);

        assert!(!fitted.oversized);
        assert!(json_len(&fitted) <= 4_096, "{}", json_len(&fitted));
        assert_eq!(fitted.content, turn.content, "the calls stay as they were");
        assert_eq!(fitted.usage, turn.usage);
        let [first, second] = fitted.decisions.as_slice() else {
            panic!("one decision for each call: {:?}", fitted.decisions);
        };
        assert!(matches!(first, ToolDecision::Deny { .. }));
        assert!(matches!(second, ToolDecision::RequireApproval { .. }));
        for decision in [first, second] {
            let (ToolDecision::Deny { reason } | ToolDecision::RequireApproval { reason }) =
                decision
            else {
                panic!("a decision with a reason: {decision:?}");
            };
            assert!(reason.ends_with(TRUNCATED), "{reason}");
            // The documented limit, not the constant: a change must show here.
            assert!(reason.len() <= 256, "{}", reason.len());
        }
    }

    #[test]
    fn a_reason_is_cut_on_a_char_boundary() {
        // Three bytes per char. 256 less the marker is 242, which is not a
        // multiple of three, so the cut must step back to a boundary.
        let turn = turn_of(vec![call("a")], vec![deny(&"€".repeat(5_000))]);
        let fitted = fit_turn(turn, 2_048);
        let [ToolDecision::Deny { reason }] = fitted.decisions.as_slice() else {
            panic!("one cut reason: {:?}", fitted.decisions);
        };
        assert!(reason.ends_with(TRUNCATED));
        assert!(reason.len() <= 256, "{}", reason.len());
        assert!(reason.len() > 200, "the cut keeps most of the limit");
    }

    #[test]
    fn a_reply_that_still_does_not_fit_becomes_a_typed_outcome() {
        let turn = turn_of(
            vec![ContentPart::Text("y".repeat(10_000)), call("c")],
            vec![deny("no")],
        );
        let fitted = fit_turn(turn.clone(), 1_024);

        assert!(fitted.oversized);
        assert_eq!(fitted.content, Vec::new());
        assert_eq!(fitted.decisions, Vec::new());
        assert!(fitted.labels.is_empty() && fitted.releases.is_empty());
        assert_eq!(fitted.usage, turn.usage, "the paid call is still counted");
        assert_eq!(fitted.stop, turn.stop);
        assert!(json_len(&fitted) <= 1_024);
    }

    // harvest-verify reads a type name that stands alone in a `proptest!`
    // body as one the macro can declare. It then counts the type, and each
    // type that holds it, as writable. So the empty values are built here.
    fn no_content() -> Vec<ContentPart> {
        Vec::new()
    }

    fn no_decisions() -> Vec<ToolDecision> {
        Vec::new()
    }

    proptest::proptest! {
        #[test]
        fn a_fitted_turn_fits_or_is_the_typed_outcome(
            text in "(\\PC|[\\x00-\\x1f]){0,2000}",
            reasons in proptest::collection::vec("(\\PC|[\\x00-\\x1f]){0,2000}", 0..4),
            cap in 300_u64..6_000,
        ) {
            let content = std::iter::once(ContentPart::Text(text))
                .chain((0..reasons.len()).map(|index| call(&format!("c{index}"))))
                .collect();
            let decisions = reasons.iter().map(|reason| deny(reason)).collect();
            let turn = turn_of(content, decisions);

            proptest::prop_assert_eq!(&fit_turn(turn.clone(), 0), &turn);
            let fitted = fit_turn(turn.clone(), cap);
            if fitted.oversized {
                proptest::prop_assert_eq!(&fitted.content, &no_content());
                proptest::prop_assert_eq!(&fitted.decisions, &no_decisions());
                proptest::prop_assert_eq!(fitted.usage, turn.usage);
            } else {
                proptest::prop_assert!(json_len(&fitted) <= cap);
                proptest::prop_assert_eq!(&fitted.content, &turn.content);
                proptest::prop_assert_eq!(fitted.decisions.len(), turn.decisions.len());
            }
            proptest::prop_assert_eq!(fit_turn(fitted.clone(), cap), fitted);
        }
    }

    #[test]
    fn the_typed_outcome_fits_a_small_cap() {
        // The builder docs say a cap of 256 bytes or more holds the outcome.
        // Check it with the widest usage numbers.
        let mut turn = turn_of(vec![call("c")], vec![deny("no")]);
        turn.usage = TokenUsage {
            input_tokens: u32::MAX,
            output_tokens: u32::MAX,
            cache_read_tokens: u32::MAX,
            cache_write_tokens: u32::MAX,
        };
        assert!(json_len(&turn.into_oversized()) <= 256);
    }

    #[test]
    fn the_default_budgets_fit_the_model_turn_start_to_close() {
        let turn = DEFAULT_MODEL_TIMEOUT
            + DEFAULT_POLICY_TIMEOUT
            + 3 * DEFAULT_CACHE_TIMEOUT
            + DEFAULT_BUDGET_TIMEOUT;
        assert!(turn < Duration::from_mins(15), "{turn:?}");
    }

    #[tokio::test]
    async fn a_stalled_budget_check_fails_retryable() {
        let harness =
            AgentHarness::new(Arc::new(NoModel)).budget_timeout(Duration::from_millis(20));
        let outcome = harness
            .check_budget(std::future::pending::<Result<(), String>>)
            .await;
        let failure = autumn_harvest::failure::parse_typed_payload(&outcome.unwrap_err()).unwrap();
        assert_eq!(
            failure.error_type,
            autumn_harvest::llm_budget::ERROR_TYPE_LLM_BUDGET_CHECK_FAILED
        );
        assert!(!failure.non_retryable);
    }

    #[tokio::test]
    async fn a_budget_refusal_passes_through() {
        let harness = AgentHarness::new(Arc::new(NoModel));
        let outcome = harness
            .check_budget(|| async { Err("refused".to_owned()) })
            .await;
        assert_eq!(outcome, Err("refused".to_owned()));
        assert_eq!(harness.check_budget(|| async { Ok(()) }).await, Ok(()));
    }

    /// A named model that answers each call with a new text.
    #[derive(Debug, Default)]
    struct CountingModel(std::sync::atomic::AtomicUsize);

    impl AgentModel for CountingModel {
        fn chat<'a>(
            &'a self,
            _request: &'a ChatRequest,
        ) -> crate::model::BoxFuture<'a, Result<crate::model::ChatResponse, AgentError>> {
            let n = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                Ok(ChatResponse {
                    content: vec![ContentPart::Text(format!("answer {n}"))],
                    stop_reason: crate::message::StopReason::EndTurn,
                    usage: TokenUsage::new(3, 2),
                })
            })
        }

        fn model_id(&self) -> Option<&str> {
            Some("m-1")
        }
    }

    fn gated_turn(text: &str) -> ModelTurnRequest {
        serde_json::from_value(serde_json::json!({
            "run_id": "run-1",
            "steps_used": 0,
            "max_steps": 4,
            "usage": TokenUsage::default(),
            "messages": [ChatMessage::text(crate::message::ChatRole::User, text)],
            "read_only": false,
        }))
        .unwrap()
    }

    /// A spent budget refuses only a turn that calls the model (issue #2913).
    #[tokio::test]
    async fn a_spent_budget_lets_a_cache_hit_through() {
        let model = Arc::new(CountingModel::default());
        let (cache, _store) = crate::response_cache::tests::cache();
        let harness =
            AgentHarness::new(Arc::clone(&model) as Arc<dyn AgentModel>).response_cache(cache);
        let turn = |text: &str, spent: bool| {
            let gate = move || {
                std::future::ready(if spent {
                    Err("spent".to_owned())
                } else {
                    Ok(())
                })
            };
            harness.model_turn_timed_in(
                gated_turn(text),
                CacheTenant::declared(None),
                |_| {},
                None,
                Timestamp::now(),
                gate,
            )
        };

        let (first, latency) = turn("hello", false).await.unwrap();
        assert!(!first.cache_hit && latency.is_some());
        let (repeat, latency) = turn("hello", true).await.expect("a hit passes a spent cap");
        assert!(repeat.cache_hit && latency.is_none());
        assert_eq!(repeat.content, first.content);
        assert_eq!(
            turn("other", true).await.unwrap_err(),
            "spent",
            "a live call is refused"
        );
        assert_eq!(model.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A model that the budget tests never call.
    #[derive(Debug)]
    struct NoModel;

    impl AgentModel for NoModel {
        fn chat<'a>(
            &'a self,
            _request: &'a ChatRequest,
        ) -> crate::model::BoxFuture<'a, Result<crate::model::ChatResponse, AgentError>> {
            Box::pin(async { Err(AgentError::new(ErrorKind::Provider, "unused")) })
        }
    }

    #[test]
    fn the_registry_holds_the_default_and_each_named_model() {
        use crate::agent::overlay::ModelRegistry;
        let harness = AgentHarness::new(Arc::new(NoModel)).model_named("cheap", Arc::new(NoModel));
        assert!(harness.has_model(DEFAULT_MODEL));
        assert!(harness.has_model("cheap"));
        assert!(!harness.has_model("other"));
        assert!(ModelRegistry::has_model(&harness, "cheap"));
        assert!(!ModelRegistry::has_model(&harness, "other"));
        let profile = crate::AgentProfile::new("support");
        let ceilings = crate::Ceilings {
            models: ["cheap", "other"].map(str::to_owned).into(),
            ..crate::Ceilings::from_profile(&profile)
        };
        for (name, registered) in [("cheap", true), ("other", false)] {
            let overlay = crate::ProfileOverlay {
                model: Some(name.to_owned()),
                ..crate::ProfileOverlay::default()
            };
            let out = crate::agent::overlay::apply(&profile, &overlay, &ceilings, &harness);
            assert_eq!(out.is_ok(), registered, "{name}");
        }
    }

    #[test]
    fn a_harness_registers_only_its_app_tools() {
        use crate::agent::overlay::ToolRegistry;
        use crate::tool::FnTool;
        let app = |name: &str| {
            FnTool::new(name, "Mine.", serde_json::json!({}), |_| async {
                Ok(serde_json::json!(1))
            })
            .shared()
        };
        let builtins = [
            crate::skill::LOAD_SKILL_TOOL,
            crate::memory::MEMORY_TOOL,
            crate::mesh::DELEGATE_TOOL,
            crate::followup::FOLLOWUP_TOOL,
        ];
        let harness = AgentHarness::new(Arc::new(NoModel))
            .tool(app("lookup"))
            .tools(builtins.map(app));
        assert!(ToolRegistry::has_tool(&harness, "lookup"));
        assert!(!ToolRegistry::has_tool(&harness, "pay"));
        for name in builtins {
            assert!(!ToolRegistry::has_tool(&harness, name), "{name}");
        }
    }

    #[test]
    fn truncate_cuts_on_a_char_boundary() {
        assert_eq!(truncate("abc", 3), "abc");
        assert_eq!(truncate("ééé", 2), "éé…[truncated]");
        assert_eq!(truncate("", 0), "");
    }

    // Issue #2481: the flag counts characters. It does not compare text.
    #[test]
    fn a_text_that_ends_with_the_mark_still_reads_as_cut() {
        let text = format!("ab{TRUNCATED}");
        assert_eq!(truncate_flagged(&text, 2), (text.clone(), true));
        assert_eq!(truncate_flagged(&text, 14), (text, false));
    }

    /// The tool of one outcome-kind case (issue #3017). Each flag is one
    /// trait answer that a case varies.
    #[derive(Debug)]
    #[allow(clippy::struct_excessive_bools)]
    struct Kinded {
        name: &'static str,
        effect: ToolEffect,
        /// A built-in on the fixed list, so a `ReadOnly` one is a trusted read.
        trusted: bool,
        confined: bool,
        /// The call writes two bytes into its workspace.
        writes: bool,
        reconciles: bool,
        /// The call waits past the tool time budget.
        sleeps: bool,
        result: fn() -> Result<serde_json::Value, AgentError>,
    }

    impl Kinded {
        const fn app(
            name: &'static str,
            result: fn() -> Result<serde_json::Value, AgentError>,
        ) -> Self {
            Self {
                name,
                effect: ToolEffect::Write,
                trusted: false,
                confined: false,
                writes: false,
                reconciles: false,
                sleeps: false,
                result,
            }
        }
    }

    impl Tool for Kinded {
        fn name(&self) -> &str {
            self.name
        }

        fn description(&self) -> &'static str {
            "A test tool."
        }

        fn input_schema(&self) -> serde_json::Value {
            serde_json::json!({"type": "object"})
        }

        fn execute<'a>(
            &'a self,
            _input: serde_json::Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<serde_json::Value, AgentError>> {
            Box::pin(async move {
                if self.sleeps {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                if let (true, Some(handle)) = (self.writes, &ctx.workspace) {
                    handle.with(|files| files.write("a", "bb"))?;
                }
                (self.result)()
            })
        }

        fn effect(&self) -> ToolEffect {
            self.effect
        }

        fn uses_workspace(&self) -> bool {
            self.writes
        }

        fn reconciles(&self) -> bool {
            self.reconciles
        }

        fn confinement(&self) -> Option<crate::reversibility::Confined> {
            self.confined
                .then(crate::reversibility::Confined::of::<Self>)
        }

        fn builtin(&self) -> Option<crate::reversibility::Builtin> {
            self.trusted
                .then(|| crate::reversibility::Builtin::entry::<Self>(crate::swarm::BOARD_TOOL))
        }
    }

    // A result is a `fn` of the type of `Kinded::result`, so it returns a
    // `Result` even when it cannot fail.
    #[allow(clippy::unnecessary_wraps)]
    fn sent() -> Result<serde_json::Value, AgentError> {
        Ok(serde_json::json!("sent"))
    }

    fn failed() -> Result<serde_json::Value, AgentError> {
        Err(AgentError::new(ErrorKind::Tool, "boom"))
    }

    fn refused() -> Result<serde_json::Value, AgentError> {
        Err(AgentError::refused("no such inbox"))
    }

    fn asks() -> Result<serde_json::Value, AgentError> {
        Err(AgentError::authorization_required(
            crate::authorization::AuthorizationRequest::new("mail"),
        ))
    }

    fn asks_badly() -> Result<serde_json::Value, AgentError> {
        Err(AgentError::authorization_required(
            crate::authorization::AuthorizationRequest::new(""),
        ))
    }

    /// A harness with each tool of the outcome-kind cases. Its workspace cap
    /// of one byte refuses each save.
    fn kinded_harness() -> AgentHarness {
        let blobs = Arc::new(crate::workspace::InMemoryWorkspaceBlobs::default());
        let store = WorkspaceStore::new(
            blobs,
            autumn_harvest::payload_codec::PayloadCodecs::default(),
        )
        .max_bytes(1);
        let confined = |name, writes, result| Kinded {
            effect: ToolEffect::Internal,
            confined: true,
            writes,
            ..Kinded::app(name, result)
        };
        let tools = [
            Kinded::app("send", sent),
            Kinded::app("send_fails", failed),
            Kinded::app("send_refuses", refused),
            Kinded {
                reconciles: true,
                ..Kinded::app("send_reconciles", failed)
            },
            Kinded {
                sleeps: true,
                ..Kinded::app("slow", sent)
            },
            Kinded::app("connect", asks),
            Kinded::app("connect_badly", asks_badly),
            confined("sandbox_fails", false, failed),
            confined("sandbox", true, sent),
            Kinded {
                effect: ToolEffect::ReadOnly,
                trusted: true,
                ..Kinded::app(crate::swarm::BOARD_TOOL, failed)
            },
            Kinded {
                effect: ToolEffect::Internal,
                writes: true,
                ..Kinded::app("scratch", sent)
            },
        ];
        let labelled =
            crate::tool::FnTool::new("labelled", "Labelled.", serde_json::json!({}), |_| async {
                Ok(serde_json::json!(1))
            })
            .label("pii")
            .shared();
        tools
            .into_iter()
            .fold(AgentHarness::new(Arc::new(NoModel)), |harness, tool| {
                harness.tool(Arc::new(tool))
            })
            .tool(labelled)
            .tool_timeout(Duration::from_millis(50))
            .workspace(store)
    }

    /// A tool-call request for `name`, opted in under `Shadow` when `rev`
    /// holds.
    fn kinded_request(name: &str, rev: bool) -> ToolCallRequest {
        let mut value = serde_json::json!({
            "run_id": "run-1",
            "step": 0,
            "call": {"id": "c1", "name": name, "arguments": {"name": "guide"}},
        });
        if rev {
            value["rev"] = serde_json::json!({
                "bound": "irreversible",
                "scope": "external",
                "retriable": false,
                "speculative": false,
                "mode": "shadow",
                "vocab": 1,
            });
        }
        serde_json::from_value(value).unwrap()
    }

    fn mounted(mut request: ToolCallRequest) -> ToolCallRequest {
        request.workspace = Some(WorkspaceMount {
            scope: WorkspaceMount::agent_scope("kinds"),
            head: None,
            generation: 1,
        });
        request
    }

    const fn unknown(cause: UnknownCause, reconcilable: bool) -> UnknownOutcome {
        UnknownOutcome {
            cause,
            reconcilable,
            attempt: 1,
        }
    }

    /// The failing test of issue #3017. An opted-in request gets the kind
    /// of each basis and of each post-execute arm. A request with no `rev`
    /// keeps its bytes: the outcome differs only in the reversibility keys.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn tool_call_with_sets_kind_only_for_an_opted_in_request() {
        type Shape = fn(ToolCallRequest) -> ToolCallRequest;
        let plain: Shape = |request| request;
        let cases: [(&str, &str, Shape, OutcomeKind, Option<UnknownOutcome>); 22] = [
            // Basis 1: a harness refusal before dispatch.
            (
                "unknown tool",
                "missing",
                plain,
                OutcomeKind::NoEffect,
                None,
            ),
            (
                "mandate",
                "send",
                |mut request| {
                    request.allowed_tools = Some(BTreeSet::from(["other".to_owned()]));
                    request
                },
                OutcomeKind::NoEffect,
                None,
            ),
            (
                "probe",
                "send",
                |mut request| {
                    request.probe_effects = Some(BTreeSet::from([ToolEffect::ReadOnly]));
                    request
                },
                OutcomeKind::NoEffect,
                None,
            ),
            (
                "read-only run",
                "send",
                |mut request| {
                    request.read_only = true;
                    request
                },
                OutcomeKind::NoEffect,
                None,
            ),
            (
                "effect set",
                "send",
                |mut request| {
                    request.allowed_effects = Some(BTreeSet::from([ToolEffect::ReadOnly]));
                    request
                },
                OutcomeKind::NoEffect,
                None,
            ),
            (
                "labels",
                "labelled",
                |mut request| {
                    request.labels = Some(BTreeSet::new());
                    request
                },
                OutcomeKind::NoEffect,
                None,
            ),
            (
                "missing skill",
                LOAD_SKILL_TOOL,
                |mut request| {
                    request.skill = Some(SkillLookup::Missing);
                    request
                },
                OutcomeKind::NoEffect,
                None,
            ),
            (
                "refused authorization",
                "connect_badly",
                plain,
                OutcomeKind::NoEffect,
                None,
            ),
            // Basis 2: any failure of a confined tool.
            (
                "confined error",
                "sandbox_fails",
                plain,
                OutcomeKind::NoEffect,
                None,
            ),
            // Basis 3: any failure of a trusted read.
            (
                "trusted read error",
                crate::swarm::BOARD_TOOL,
                plain,
                OutcomeKind::NoEffect,
                None,
            ),
            // Basis 4: `Refused` from a compiled-in tool.
            (
                "compiled-in refusal",
                "send_refuses",
                plain,
                OutcomeKind::NoEffect,
                None,
            ),
            // A result, a found skill and an authorization request.
            ("success", "send", plain, OutcomeKind::Effect, None),
            (
                "found skill",
                LOAD_SKILL_TOOL,
                |mut request| {
                    request.skill = Some(SkillLookup::Found("Read the guide.".to_owned()));
                    request
                },
                OutcomeKind::Effect,
                None,
            ),
            (
                "authorization",
                "connect",
                plain,
                OutcomeKind::AwaitingAuthorization,
                None,
            ),
            // Any other error of a tool that the harness does not hold.
            (
                "tool error",
                "send_fails",
                plain,
                OutcomeKind::Unknown,
                Some(unknown(UnknownCause::ToolError, false)),
            ),
            (
                "reconcilable tool error",
                "send_reconciles",
                plain,
                OutcomeKind::Unknown,
                Some(unknown(UnknownCause::ToolError, true)),
            ),
            (
                "timeout",
                "slow",
                plain,
                OutcomeKind::Unknown,
                Some(unknown(UnknownCause::Timeout, false)),
            ),
            // The post-execute discard: the read-only refusal and the save
            // cap. A confined tool gives `NoEffect`, any other `Effect`.
            (
                "read-only discard, confined",
                "sandbox",
                |request| {
                    let mut request = mounted(request);
                    request.read_only = true;
                    request
                },
                OutcomeKind::NoEffect,
                None,
            ),
            (
                "read-only discard, app",
                "scratch",
                |request| {
                    let mut request = mounted(request);
                    request.read_only = true;
                    request
                },
                OutcomeKind::Effect,
                None,
            ),
            (
                "save cap, confined",
                "sandbox",
                mounted,
                OutcomeKind::NoEffect,
                None,
            ),
            (
                "save cap, app",
                "scratch",
                mounted,
                OutcomeKind::Effect,
                None,
            ),
            // A confined call that succeeds still took effect in its files.
            (
                "confined success",
                "sandbox",
                plain,
                OutcomeKind::Effect,
                None,
            ),
        ];
        let harness = kinded_harness();
        for (case, name, shape, kind, facts) in cases {
            let opted = harness
                .tool_call_with(
                    shape(kinded_request(name, true)),
                    CancellationToken::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(opted.kind, Some(kind), "{case}: {opted:?}");
            assert_eq!(opted.unknown, facts, "{case}: {opted:?}");
            let bare = harness
                .tool_call_with(
                    shape(kinded_request(name, false)),
                    CancellationToken::new(),
                    None,
                )
                .await
                .unwrap();
            // The timeout is the fault path P1 (issue #3018). It records its
            // kind in every mode, so its bare twin has the kind too.
            let fault = case == "timeout";
            assert_eq!(bare.kind, fault.then_some(kind), "{case}");
            assert_eq!(bare.unknown, facts.filter(|_| fault), "{case}");
            let strip = |outcome: &ToolOutcome| {
                let mut stripped = serde_json::to_value(outcome).unwrap();
                for key in ["class", "kind", "unknown"] {
                    stripped.as_object_mut().unwrap().remove(key);
                }
                stripped
            };
            assert_eq!(strip(&opted), strip(&bare), "{case}");
        }
        // The re-check refuses only an opted-in call, so it has no bare twin.
        let mut enforced = kinded_request("send", true);
        enforced.rev = serde_json::from_value(serde_json::json!({
            "bound": "clean",
            "scope": "read_only",
            "retriable": false,
            "speculative": false,
            "mode": "enforce",
            "vocab": 1,
        }))
        .unwrap();
        let refused = harness
            .tool_call_with(enforced, CancellationToken::new(), None)
            .await
            .unwrap();
        assert!(
            refused.content.contains("call the tool again"),
            "{refused:?}"
        );
        assert_eq!(refused.kind, Some(OutcomeKind::NoEffect));
        assert_eq!(refused.unknown, None);
    }

    fn escaped_error() -> Result<serde_json::Value, AgentError> {
        Err(AgentError::new(ErrorKind::Tool, "\u{0}\"".repeat(4_000)))
    }

    #[allow(clippy::unnecessary_wraps)]
    fn escaped_output() -> Result<serde_json::Value, AgentError> {
        Ok(serde_json::json!("\u{1f}\\".repeat(4_000)))
    }

    fn escaped_ask() -> Result<serde_json::Value, AgentError> {
        Err(AgentError::authorization_required(
            crate::authorization::AuthorizationRequest::new("mail")
                .connect_url("https://example.com/connect")
                .reason("\u{0}\"".repeat(12)),
        ))
    }

    /// A tool name of 64 characters that a timeout text repeats.
    const LONG_NAME: &str = "a_tool_name_that_is_long_enough_to_fill_the_whole_name_limit_xyz";

    /// Lesson (a) of phase 1, end to end: an opted-in outcome with its kind
    /// fits a small cap with escape-heavy content, and keeps its kind. The
    /// kind never changes what the call does: the opted-in outcome has the
    /// error flag, the authorization request and the head of a bare one.
    #[tokio::test]
    async fn an_opted_in_outcome_keeps_its_kind_under_a_small_cap() {
        let mut waits = 0;
        for cap in [1_024, 2_048, 4_096] {
            let harness = [
                Kinded::app("error", escaped_error),
                Kinded::app("output", escaped_output),
                Kinded::app("ask", escaped_ask),
                Kinded {
                    reconciles: true,
                    ..Kinded::app("idempotent", escaped_error)
                },
                // The text of a timeout names the tool (issue #3018).
                Kinded {
                    sleeps: true,
                    ..Kinded::app(LONG_NAME, sent)
                },
            ]
            .into_iter()
            .fold(AgentHarness::new(Arc::new(NoModel)), |harness, tool| {
                harness.tool(Arc::new(tool))
            })
            .tool_timeout(Duration::from_millis(50))
            .max_result_bytes(cap);
            for (name, kind) in [
                ("error", OutcomeKind::Unknown),
                ("idempotent", OutcomeKind::Unknown),
                (LONG_NAME, OutcomeKind::Unknown),
                ("output", OutcomeKind::Effect),
                ("ask", OutcomeKind::AwaitingAuthorization),
                ("missing", OutcomeKind::NoEffect),
            ] {
                let outcome = harness.tool_call(kinded_request(name, true)).await.unwrap();
                let bare = harness
                    .tool_call(kinded_request(name, false))
                    .await
                    .unwrap();
                assert_eq!(outcome.is_error, bare.is_error, "{cap} {name}");
                assert_eq!(outcome.authorization, bare.authorization, "{cap} {name}");
                assert_eq!(outcome.workspace, bare.workspace, "{cap} {name}");
                if name == LONG_NAME {
                    for timed_out in [&outcome, &bare] {
                        let content: serde_json::Value =
                            serde_json::from_str(&timed_out.content).unwrap();
                        assert_eq!(content["error"], OUTCOME_UNKNOWN, "{cap}: {timed_out:?}");
                        assert!(json_len(timed_out) <= cap, "{cap}: {timed_out:?}");
                    }
                }
                // A request too large for the cap is a refused
                // authorization, for the bare call too.
                let kind = if name == "ask" && bare.authorization.is_none() {
                    OutcomeKind::NoEffect
                } else {
                    kind
                };
                waits += usize::from(kind == OutcomeKind::AwaitingAuthorization);
                assert!(
                    json_len(&outcome) <= cap,
                    "{cap} {name}: {}",
                    json_len(&outcome)
                );
                assert_eq!(outcome.kind, Some(kind), "{cap} {name}");
                assert_eq!(
                    outcome.unknown.is_some(),
                    kind == OutcomeKind::Unknown,
                    "{cap} {name}"
                );
                assert_eq!(
                    outcome.class.is_some(),
                    name != "missing",
                    "{cap} {name}: the class fits too"
                );
            }
        }
        assert!(waits > 0, "one cap holds the authorization request");
    }

    /// Blobs whose every put fails with a retryable error.
    #[derive(Debug, Default)]
    struct DownBlobs(crate::workspace::InMemoryWorkspaceBlobs);

    impl crate::workspace::WorkspaceBlobs for DownBlobs {
        fn put<'a>(
            &'a self,
            _scope: &'a str,
            _digest: &'a str,
            _bytes: Vec<u8>,
        ) -> BoxFuture<'a, Result<(), AgentError>> {
            let err = AgentError::new(ErrorKind::Unavailable, "the store is down");
            Box::pin(std::future::ready(Err(err)))
        }

        fn get<'a>(
            &'a self,
            scope: &'a str,
            digest: &'a str,
        ) -> BoxFuture<'a, Result<Option<Vec<u8>>, AgentError>> {
            self.0.get(scope, digest)
        }

        fn list<'a>(&'a self, scope: &'a str) -> BoxFuture<'a, Result<Vec<String>, AgentError>> {
            self.0.list(scope)
        }

        fn delete<'a>(
            &'a self,
            scope: &'a str,
            digest: &'a str,
        ) -> BoxFuture<'a, Result<bool, AgentError>> {
            self.0.delete(scope, digest)
        }
    }

    /// Lesson (a) for P2 (issue #3019). The output of a call whose save
    /// failed, with its note, fits a small cap with escape-heavy content.
    /// The note leads the content, so a cut keeps it. The opted-in and the
    /// bare call read the same, and both record `Effect`.
    #[tokio::test]
    async fn a_not_saved_outcome_fits_the_result_cap_and_keeps_its_note() {
        for cap in [1_024, 2_048, 4_096, DEFAULT_MAX_ACTIVITY_RESULT_BYTES] {
            let store = WorkspaceStore::new(
                Arc::new(DownBlobs::default()),
                autumn_harvest::payload_codec::PayloadCodecs::default(),
            );
            let harness = AgentHarness::new(Arc::new(NoModel))
                .tool(Arc::new(Kinded {
                    writes: true,
                    ..Kinded::app("writes", escaped_output)
                }))
                .tool(Arc::new(Kinded {
                    effect: ToolEffect::Internal,
                    confined: true,
                    writes: true,
                    ..Kinded::app("confined", escaped_output)
                }))
                .workspace(store)
                .max_result_bytes(cap);
            for rev in [true, false] {
                let outcome = harness
                    .tool_call(mounted(kinded_request("writes", rev)))
                    .await
                    .expect("a failed save after a write is an outcome");
                assert!(
                    json_len(&outcome) <= cap,
                    "{cap} {rev}: {}",
                    json_len(&outcome)
                );
                assert!(!outcome.is_error, "{cap} {rev}");
                assert!(
                    outcome.content.starts_with(NOT_SAVED_NOTE),
                    "{cap} {rev}: {}",
                    outcome.content
                );
                assert_eq!(outcome.workspace, None, "{cap} {rev}");
                assert_eq!(outcome.kind, Some(OutcomeKind::Effect), "{cap} {rev}");
                assert_eq!(outcome.unknown, None, "{cap} {rev}");
                assert_eq!(outcome.class.is_some(), rev, "{cap} {rev}");
                let err = harness
                    .tool_call(mounted(kinded_request("confined", rev)))
                    .await
                    .expect_err("a confined call runs again");
                assert!(err.contains(WORKSPACE_STORE_FAILED), "{cap} {rev}: {err}");
            }
        }
    }

    /// The first `n` characters of `text`. It is outside `proptest!` for
    /// the reason above `no_content`.
    fn first_chars(text: &str, n: usize) -> String {
        text.chars().take(n).collect()
    }

    proptest::proptest! {
        // Issue #2481: the flag is set exactly when characters drop.
        #[test]
        fn the_cut_flag_matches_the_character_count(
            text in "\\PC{0,64}",
            limit in 0_usize..80,
        ) {
            let (shown, cut) = truncate_flagged(&text, limit);
            proptest::prop_assert_eq!(cut, text.chars().count() > limit);
            let want = if cut {
                format!("{}{TRUNCATED}", first_chars(&text, limit))
            } else {
                text.clone()
            };
            proptest::prop_assert_eq!(&shown, &want);
            proptest::prop_assert_eq!(shown, truncate(&text, limit));
        }
    }
}
