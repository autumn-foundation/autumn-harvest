//! A durable agent: the agent loop as a keyed entity (issue #2263).
//!
//! An [`Agent`] is a named, long-lived actor. It owns its state, handles one
//! op at a time, and survives a crash. The design is in `docs/design/DESIGN-2262.md`.
//!
//! | Agent concept | Harvest part |
//! |---|---|
//! | Address | An [`AgentId`], `<kind>/<name>`. It is the workflow id. |
//! | Inbox | Signals named `harvest.entity.op` that hold an [`AgentOp`] |
//! | Config | An [`AgentProfile`] for each kind, on the harness |
//! | One op | One segment of the agent loop, with the whole harness |
//! | State | [`AgentState`]: the transcript, the flow labels and the counters |
//! | Checkpoint | Continue-as-new. The state rides in the input. |
//!
//! # Guarantees
//!
//! - **One op in flight.** The entity loop awaits each op to its end.
//! - **An acknowledged op is never lost.** The engine stores each signal
//!   before it acknowledges it. A paused agent holds work in its state and
//!   runs it, in order, when it resumes.
//! - **Replay rebuilds the transcript.** Each model turn and each tool call is
//!   a recorded activity. Each op ends with a recorded state snapshot.
//! - **A failed op keeps the transcript as it was.** It keeps the flow labels
//!   and the tokens that its tools and turns used.
//! - **Names never repeat.** Each segment gets the run id
//!   `<incarnation>:s<n>`. The state carries the tool-round counter, so
//!   approval names stay unique for the life of the agent.
//!
//! # Send an op
//!
//! On SQLite, call `sqlite::send`. On Postgres, call `postgres::send`. Each
//! one sends a signal-with-start to the workflow `agent`. It uses the agent
//! id as the workflow id, `{}` as the input, and [`Agent::payload`] as the
//! payload. Each link is plain text, because each module is behind its own
//! feature.

pub mod dedupe;
pub mod inbox;
pub mod overlay;
pub mod overlay_diff;
pub mod overlay_store;
pub mod profile_read;
pub mod wake;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::entity::{ENTITY_OP_SIGNAL, Entity, EntityMessage, Wake};
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::time::Timestamp;
use serde::{Deserialize, Serialize};

use crate::authorization::{DEFAULT_AUTHORIZATION_TIMEOUT_SECS, Principal};
use crate::consolidate::{
    ConsolidateTask, ConsolidationReport, EpisodeAppend, EpisodeResetRequest,
    agent_consolidate_info, agent_episode_append_info, agent_episode_reset_info, episode_scope,
};
use crate::context_reset::{ContextReset, ProgressNotes};
use crate::delivery::{Report, ReportSource, is_silent, report_text};
use crate::episode::{Appended, ConsolidationTrigger, Episode, EpisodeReset, EpisodeSettings};
use crate::flow::Released;
use crate::followup::{Followups, Planned, WAKE_MESSAGE};
use crate::heartbeat::{DEFAULT_HEARTBEAT_PROMPT, HeartbeatTask};
use crate::loop_guard::LoopGuard;
use crate::memory::{EditKey, MemoryScope, READ_ONLY_SNAPSHOT_PATCH, SnapshotAccess};
use crate::mesh::{Mandate, Refusal};
use crate::message::{ChatMessage, ChatRole, RunId, SessionId};
use crate::reversibility::metrics;
use crate::reversibility::pivot::UnitState;
use crate::reversibility::{
    Demotion, RevCounters, RevMode, RevRun, SIGNAL_DEMOTION_CLEAR, UnitSeed, Waiver, WaiverSource,
    apply_clear_payload, read_mode, segment_waivers,
};
use crate::sampling::{OpSample, SampleFailure, sample_task};
use crate::skill::SkillText;
use crate::transcript::KeptWindow;
use crate::types::{AgentStop, AgentTask, DEFAULT_APPROVAL_TIMEOUT_SECS, DEFAULT_MAX_STEPS};
use crate::workflow::{
    DueReadbacks, Member, Outbox, Progress, Run, SteerBook, Tree, boxed_run_segment, deliver,
    discover, harness, readbacks, rev_ceiling,
};
use crate::workspace::{WorkspaceMount, WorkspaceRef};
use autumn_harvest::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES;
use dedupe::Inbound;
use inbox::{Admit, InboxStatus, OpClass, admit};
use overlay_store::OverlayVersion;
use profile_read::{OverlayRead, ProfileRead, overlaid, reloaded};

/// The registered workflow name of a durable agent.
pub const AGENT_WORKFLOW_NAME: &str = "agent";

/// The most bytes of [`AgentState::last_error`].
pub const MAX_ERROR_BYTES: usize = 1_024;

/// The most work ops that a paused agent holds. A later op fails, and
/// [`AgentState::last_error`] names it.
pub const MAX_HELD_OPS: usize = 256;

/// The default bound on the transcript, in messages.
pub const DEFAULT_WINDOW: u32 = 200;

/// The longest agent name, in bytes.
pub const MAX_AGENT_NAME_BYTES: usize = 200;

/// The search attribute that holds the overlay version of the last op that
/// read a profile, for example `"v2"` (issue #2372).
pub const PROFILE_VERSION_ATTR: &str = "agent_profile_version";

/// The patch gate of the episode reset in `Control::ResetMemory` (issue
/// #2454). A run recorded before it replays with no reset activity.
const EPISODE_RESET_PATCH: &str = "agent_episode_reset";

/// The patch gate of the lesson erase in `Control::ResetMemory`.
const LESSON_ERASE_PATCH: &str = "agent_lesson_erase";

/// The patch gate of the store counts in `Control::ResetMemory`. The memory
/// reset counts its entries, and the transcript windows of the agent go. A
/// run recorded before it replays the plain memory reset.
const STORE_COUNTS_PATCH: &str = "agent_store_counts";

/// The signal that interrupts the op that an agent runs (issue #2265).
///
/// Its payload is an [`Interrupt`]. The next op drops an interrupt that
/// arrives while no op runs or while an op waits on its readback.
pub const INTERRUPT_SIGNAL: &str = "agent.interrupt";

/// The signal that adds a message to the op that an agent runs (issue
/// #2265). Its payload is a [`Steer`].
pub const STEER_SIGNAL: &str = "agent.steer";

/// Why a text is not a valid [`AgentId`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AgentIdError {
    /// The id has no `/` between the kind and the name.
    #[error("an agent id is <kind>/<name>, got {0:?}")]
    Shape(String),
    /// The kind is not a valid agent name.
    #[error("the agent kind {0:?} is not valid: use 1 to 64 of a-z, 0-9, _ and -")]
    Kind(String),
    /// The name is empty, too long, or holds a space or a control character.
    #[error("the agent name {0:?} is not valid: use 1 to 200 printable ASCII bytes, no space")]
    Name(String),
}

/// The address of a durable agent: `<kind>/<name>`.
///
/// The kind selects the [`AgentProfile`]. The name tells agents of one kind
/// apart, for example `support/acct-42`. The id is the workflow id.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct AgentId(String);

impl AgentId {
    /// The id of the agent `name` of the kind `kind`.
    ///
    /// # Errors
    ///
    /// Returns an error when `kind` or `name` is not valid.
    pub fn new(kind: &str, name: &str) -> Result<Self, AgentIdError> {
        Self::parse(&format!("{kind}/{name}"))
    }

    /// Read an id from its text form.
    ///
    /// # Errors
    ///
    /// Returns an error when the text is not `<kind>/<name>`, or a part is not
    /// valid.
    pub fn parse(text: &str) -> Result<Self, AgentIdError> {
        let (kind, name) = text
            .split_once('/')
            .ok_or_else(|| AgentIdError::Shape(text.to_owned()))?;
        if !crate::mesh::valid_name(kind) {
            return Err(AgentIdError::Kind(kind.to_owned()));
        }
        let printable = name.bytes().all(|byte| byte.is_ascii_graphic());
        if name.is_empty() || name.len() > MAX_AGENT_NAME_BYTES || !printable {
            return Err(AgentIdError::Name(name.to_owned()));
        }
        Ok(Self(text.to_owned()))
    }

    /// The kind: the part before the first `/`.
    #[must_use]
    pub fn kind(&self) -> &str {
        self.0.split_once('/').map_or("", |(kind, _)| kind)
    }

    /// The name: the part after the first `/`.
    #[must_use]
    pub fn name(&self) -> &str {
        self.0.split_once('/').map_or("", |(_, name)| name)
    }

    /// The id as text. It is the workflow id.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for AgentId {
    type Error = AgentIdError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::parse(&text)
    }
}

impl From<AgentId> for String {
    fn from(id: AgentId) -> Self {
        id.0
    }
}

impl std::fmt::Display for AgentId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// How a message treats the op that runs when it arrives (issue #2265).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Urgency {
    /// Run after the current op.
    #[default]
    Queue,
    /// Join the current op before its next model turn. With no op running,
    /// run as a queued message. It needs a message id.
    Steer,
    /// Stop the current op, then run.
    Interrupt,
}

impl Urgency {
    /// `true` for [`Urgency::Queue`], the default.
    #[must_use]
    pub const fn is_queue(&self) -> bool {
        matches!(self, Self::Queue)
    }
}

/// A message from a person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserMessage {
    /// The text for the agent.
    pub text: String,
    /// An id that the client chose. Use it as the idempotency key of the send.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// How the message treats the op that runs.
    #[serde(default, skip_serializing_if = "Urgency::is_queue")]
    pub urgency: Urgency,
    /// The strategy of the op. With one, the op runs its draws through the
    /// core of `agent_sample`. The policy of the kind and the mandate of
    /// the agent apply. A steer message with a strategy runs as its own op.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample: Option<OpSample>,
    /// The end user that the op acts for (issue #2954). The app sets it
    /// from the user who sent the message. Each tool call of the op sees
    /// it. A heartbeat, a follow-up and a peer message act for nobody.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<Principal>,
}

/// The payload of [`STEER_SIGNAL`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Steer {
    /// The text for the agent.
    pub text: String,
    /// The id of the message. The op with this id is then a no-op.
    pub message_id: String,
    /// The end user of the message (issue #2954). A segment takes the steer
    /// only when it acts for the same end user. Any other steer runs as its
    /// own op, so its text never runs under the credentials of another user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<Principal>,
}

/// The payload of [`INTERRUPT_SIGNAL`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Interrupt {
    /// The id of the message that comes with the interrupt, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
}

/// A control op. It applies at once, also while the agent is paused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Control {
    /// Hold every later work op until a resume.
    Pause {
        /// Why, for the audit trail.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Run the held ops in order, then take new ones.
    Resume,
    /// Clear the memory of the agent. Also remove each lesson of the kind
    /// that names the agent, so a lesson that other agents share goes too.
    ResetMemory,
    /// Clear the transcript, its progress notes and its flow labels. The
    /// labels of the memory notes and of the workspace files stay.
    ClearTranscript,
    /// Delete every workspace snapshot of the agent (issue #2274). The next
    /// op starts with an empty workspace.
    ResetWorkspace,
    /// Set the heartbeat of this agent (issue #2266). It overrides the
    /// heartbeat of the profile.
    SetHeartbeat {
        /// The new setting.
        setting: HeartbeatSetting,
    },
    /// Read the profile of the kind again. A good read ends the run at a
    /// checkpoint, so the next op runs on the profile that the next run
    /// reads. A failed read keeps the run and names the error.
    ///
    /// A waiting op that does not fit the checkpoint input runs first, on
    /// the old profile. Send this op only after every worker can decode it.
    ReloadProfile,
}

/// The heartbeat of one agent (issue #2266).
///
/// A tick is an op in the inbox, so it never runs at the same time as a
/// message. A tick is unattended. It is read-only unless `allow_actions` is
/// set.
// The flags are independent switches on a recorded payload.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentHeartbeat {
    /// The time between two ticks, in seconds. The next tick is due one
    /// interval after a tick runs, so a late tick never piles up.
    pub every_secs: u64,
    /// The user message of a tick.
    #[serde(default = "default_heartbeat_prompt")]
    pub prompt: String,
    /// Ask the harness precheck before a tick. A `false` answer skips the
    /// tick with no model call.
    #[serde(default)]
    pub precheck: bool,
    /// Let a tick run tools that write or act outside. Off by default.
    #[serde(default)]
    pub allow_actions: bool,
    /// Let a tick write its memory. Off by default.
    #[serde(default)]
    pub allow_memory_writes: bool,
    /// The bound on tool rounds in one tick. `None` takes the profile bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_steps: Option<u32>,
    /// The bound on tokens in one tick. `None` takes the profile bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_total_tokens: Option<u32>,
    /// The harness model of a tick (issue #2271). `None` takes the profile
    /// model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
}

fn default_heartbeat_prompt() -> String {
    DEFAULT_HEARTBEAT_PROMPT.to_owned()
}

/// The shortest interval of a custom heartbeat, unless the profile ticks
/// faster.
pub const MIN_CUSTOM_HEARTBEAT_SECS: u64 = 60;

/// The smaller of two bounds, where `None` is no bound.
fn min_bound(a: Option<u32>, b: Option<u32>) -> Option<u32> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (bound, None) | (None, bound) => bound,
    }
}

impl AgentHeartbeat {
    /// This heartbeat as a `Control::SetHeartbeat` may set it under
    /// `profile`: it can only narrow the profile.
    ///
    /// Any client that can signal the agent can send the control. So a flag
    /// holds only when the profile heartbeat sets it too. Each bound is at
    /// most the profile bound. The interval is at least
    /// [`MIN_CUSTOM_HEARTBEAT_SECS`], or the profile interval when that is
    /// shorter. A model that the profile mandate forbids falls back to the
    /// profile model.
    #[must_use]
    pub fn narrowed(mut self, profile: Option<&AgentProfile>) -> Self {
        let base = profile.and_then(|profile| profile.heartbeat.as_ref());
        self.allow_actions &= base.is_some_and(|base| base.allow_actions);
        self.allow_memory_writes &= base.is_some_and(|base| base.allow_memory_writes);
        let floor = base.map_or(MIN_CUSTOM_HEARTBEAT_SECS, |base| {
            base.every_secs.clamp(1, MIN_CUSTOM_HEARTBEAT_SECS)
        });
        self.every_secs = self.every_secs.max(floor);
        if let Some(profile) = profile {
            let steps = base
                .and_then(|base| base.max_steps)
                .unwrap_or(profile.max_steps);
            self.max_steps = Some(self.max_steps.unwrap_or(steps).min(steps));
            let tokens = min_bound(
                base.and_then(|base| base.max_total_tokens),
                profile.max_total_tokens,
            );
            self.max_total_tokens = min_bound(self.max_total_tokens, tokens);
            let forbidden = profile
                .mandate
                .as_ref()
                .is_some_and(|mandate| !mandate.allows_model(self.model.as_deref()));
            if forbidden {
                self.model = None;
            }
        }
        self
    }

    /// A read-only heartbeat every `every`, with the default prompt.
    ///
    /// The interval rounds up to whole seconds, and it is at least one
    /// second.
    #[must_use]
    pub fn every(every: Duration) -> Self {
        Self {
            every_secs: AgentTask::new_timeout_secs(every).max(1),
            prompt: default_heartbeat_prompt(),
            precheck: false,
            allow_actions: false,
            allow_memory_writes: false,
            max_steps: None,
            max_total_tokens: None,
            model: None,
        }
    }

    /// Run each tick on the harness model `name`, such as a cheap one.
    #[must_use]
    pub fn model(mut self, name: impl Into<String>) -> Self {
        self.model = Some(name.into());
        self
    }

    /// Set the user message of a tick.
    #[must_use]
    pub fn prompt(mut self, prompt: impl Into<String>) -> Self {
        self.prompt = prompt.into();
        self
    }

    /// Ask the harness precheck before each tick.
    #[must_use]
    pub const fn precheck(mut self) -> Self {
        self.precheck = true;
        self
    }

    /// Let a tick run tools that write or act outside.
    #[must_use]
    pub const fn allow_actions(mut self) -> Self {
        self.allow_actions = true;
        self
    }

    /// The interval in milliseconds. It is at least one second.
    #[must_use]
    pub fn every_ms(&self) -> i64 {
        i64::try_from(self.every_secs.max(1))
            .unwrap_or(i64::MAX)
            .saturating_mul(1_000)
    }
}

/// The heartbeat setting of one agent (issue #2266).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
#[non_exhaustive]
pub enum HeartbeatSetting {
    /// Use the heartbeat of the profile, if any.
    #[default]
    Profile,
    /// No heartbeat for this agent.
    Off,
    /// This heartbeat for this agent.
    Custom {
        /// The heartbeat.
        heartbeat: AgentHeartbeat,
    },
}

/// A message from another agent (issue #2269).
///
/// The sender sends it with the key `<from>:<seq>`. The engine dedupes that
/// key across the run chain of the receiver. The receiver also keeps the
/// applied numbers of each sender, see [`dedupe`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerEnvelope {
    /// The sender id that the receiver dedupes on. A durable sender sends
    /// `<agent id>@<incarnation>`, and an `agent_loop` sender its run id.
    pub from: String,
    /// The name of the sending agent, from its mandate.
    pub sender: String,
    /// The number of the message, from 1 for each sender.
    pub seq: u64,
    /// The task for the receiver.
    pub text: String,
    /// The authority of the receiver, from `Mandate::outbound`. The receiver
    /// can only narrow it. It decodes strictly: an unknown key fails the
    /// op, so a receiver never drops a cap that a newer sender adds. A held
    /// message in the agent state reads the same way.
    #[serde(deserialize_with = "crate::mesh::strict_mandate")]
    pub mandate: Mandate,
    /// The flow labels of the sender. They taint the receiver.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub flow_labels: BTreeSet<String>,
    /// The durable promise that takes the reply, if the sender waits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    /// The workflow ids that wait on this message, the sender last. A send
    /// to one of them is a deadlock.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting: Vec<String>,
    /// The mesh of the sender (issue #2272).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mesh: Option<String>,
    /// The strategy of the op. The accepted mandate caps its draws, so a
    /// receiver never runs more draws than its caller allows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample: Option<OpSample>,
}

/// The reply to a [`PeerEnvelope`]. It settles the promise of the sender.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PeerReply {
    /// How the segment of the receiver ended, when it ran.
    pub stop: Option<AgentStop>,
    /// The answer of the receiver.
    pub answer: String,
    /// Why the receiver refused the message, if it did.
    pub refusal: Option<Refusal>,
    /// The error of a failed segment.
    pub error: Option<String>,
    /// The flow labels of the receiver after the segment. They taint the
    /// sender.
    pub flow_labels: BTreeSet<String>,
    /// The tokens of the segment of the receiver.
    pub tokens: u64,
}

/// One op in the inbox of an agent.
///
/// The wire form is internally tagged by `type`. A tick op does not decode
/// from a signal: only the agent itself makes one.
///
/// An op that holds a key of the refine policy fails to decode (issue
/// #2394). So no op can carry a policy into the refine loop. See
/// [`policy_key`](crate::refine::policy::policy_key). An op that holds a
/// name of [`SAMPLING_POLICY_FIELDS`](crate::sampling::SAMPLING_POLICY_FIELDS)
/// fails too (issue #2439). The decoder reads the op as JSON first, so an
/// op decodes only from a self-describing format. Each op is JSON on the
/// wire and in history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", remote = "Self")]
#[non_exhaustive]
// `PeerMessage` holds its envelope inline for harvest-verify. See there.
#[allow(clippy::large_enum_variant)]
pub enum AgentOp {
    /// A message from a person.
    UserMessage(UserMessage),
    /// A control op.
    Control(Control),
    /// A message from another agent (issue #2269).
    ///
    /// The envelope is not boxed. A box deref is a raw pointer in MIR, and
    /// `harvest-verify` cannot prove a workflow that reads one.
    PeerMessage(PeerEnvelope),
    /// A heartbeat tick (issue #2266). Only the wake hook makes it, so it
    /// does not decode from a signal.
    #[serde(skip_deserializing)]
    HeartbeatTick,
    /// A booked follow-up is due (issue #2266). Only the wake hook makes it.
    #[serde(skip_deserializing)]
    FollowupDue,
    /// The period of a spent mesh budget ended (issue #2272). Only the wake
    /// hook makes it.
    #[serde(skip_deserializing)]
    Unpark,
}

impl Serialize for AgentOp {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        Self::serialize(self, serializer)
    }
}

/// The wire form is internally tagged, so the fields of each variant are at
/// the top level. A signal therefore never carries a policy.
impl<'de> Deserialize<'de> for AgentOp {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = serde_json::Value::deserialize(deserializer)?;
        crate::sampling::refuse_policy_fields::<D::Error>(&value, "an AgentOp")?;
        if let Some(key) = crate::refine::policy::policy_key(&value) {
            return Err(D::Error::custom(format!(
                "an agent op never carries the refine policy key {key:?}"
            )));
        }
        Self::deserialize(value).map_err(D::Error::custom)
    }
}

impl AgentOp {
    /// A message from a person.
    #[must_use]
    pub fn message(text: impl Into<String>) -> Self {
        Self::UserMessage(UserMessage {
            text: text.into(),
            message_id: None,
            urgency: Urgency::Queue,
            sample: None,
            principal: None,
        })
    }

    /// A message from a person, with the id that the client chose.
    #[must_use]
    pub fn message_with_id(text: impl Into<String>, message_id: impl Into<String>) -> Self {
        Self::UserMessage(UserMessage {
            text: text.into(),
            message_id: Some(message_id.into()),
            urgency: Urgency::Queue,
            sample: None,
            principal: None,
        })
    }

    /// Act for the end user of `principal` (issue #2954). It sets
    /// [`UserMessage::principal`]. Any other op acts for nobody, so it
    /// stays as it is.
    #[must_use]
    pub fn acting_for(mut self, principal: Principal) -> Self {
        if let Self::UserMessage(message) = &mut self {
            message.principal = Some(principal);
        }
        self
    }

    /// A message from another agent.
    #[must_use]
    pub const fn peer(envelope: PeerEnvelope) -> Self {
        Self::PeerMessage(envelope)
    }

    /// A message with an id and an urgency. See [`Urgency`].
    #[must_use]
    pub fn urgent(
        text: impl Into<String>,
        message_id: impl Into<String>,
        urgency: Urgency,
    ) -> Self {
        Self::UserMessage(UserMessage {
            text: text.into(),
            message_id: Some(message_id.into()),
            urgency,
            sample: None,
            principal: None,
        })
    }

    /// Run the op with the strategy `sample`.
    ///
    /// Only a message from a person or a peer carries a strategy. Each
    /// other op stays as it is.
    #[must_use]
    pub fn with_sample(self, sample: OpSample) -> Self {
        match self {
            Self::UserMessage(mut message) => {
                message.sample = Some(sample);
                Self::UserMessage(message)
            }
            Self::PeerMessage(mut envelope) => {
                envelope.sample = Some(sample);
                Self::PeerMessage(envelope)
            }
            other => other,
        }
    }

    /// The class of the op for the inbox kernel.
    #[must_use]
    pub const fn class(&self) -> OpClass {
        match self {
            Self::UserMessage(_) | Self::PeerMessage(_) => OpClass::Work,
            Self::Control(_) | Self::Unpark => OpClass::Control,
            Self::HeartbeatTick | Self::FollowupDue => OpClass::Tick,
        }
    }
}

/// Where the memory of an agent lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AgentMemory {
    /// No memory.
    #[default]
    None,
    /// The `MemoryStore` of the harness, in the scope `agent:<id>`.
    Store,
    /// The blocks in the state of the agent (issue #2273). The workflow runs
    /// the `memory` tool itself, so an edit commits with the op. No store
    /// and no edit key are involved.
    State,
}

/// The config of one kind of agent.
///
/// The harness holds one profile for each kind. The agent reads its profile
/// once per run, through a recorded activity, so a deploy changes the next
/// run only. With an overlay store, each op also reads the active overlay
/// through a recorded activity, so an activation changes the next op only.
// The flags are independent switches on a recorded payload.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentProfile {
    /// The kind that this profile configures.
    pub kind: String,
    /// The system prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    /// The bound on tool rounds in one op.
    #[serde(default = "default_max_steps")]
    pub max_steps: u32,
    /// The bound on provider-reported tokens in one op.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_total_tokens: Option<u32>,
    /// The output cap of one model call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    /// How long a gated call waits for a decision.
    #[serde(default = "default_approval_timeout")]
    pub approval_timeout_secs: u64,
    /// How long a call waits for the end user to connect an account (issue
    /// #2954).
    #[serde(
        default = "default_authorization_timeout",
        skip_serializing_if = "crate::types::is_default_authorization_timeout"
    )]
    pub authorization_timeout_secs: u64,
    /// The activity-input cap of the workers. See
    /// [`AgentTask::max_request_bytes`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_request_bytes: Option<u64>,
    /// Refuse every tool call that writes or acts outside the app.
    #[serde(default)]
    pub read_only: bool,
    /// Send each answer to the harness delivery.
    #[serde(default)]
    pub deliver: bool,
    /// Where the memory of the agent lives.
    #[serde(default)]
    pub memory: AgentMemory,
    /// The authority of the agent, and the peers it may ask.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mandate: Option<Mandate>,
    /// The tenant that scopes the response cache.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// The loop guard of each op.
    #[serde(default)]
    pub loop_guard: LoopGuard,
    /// The bound on the transcript, in messages. The agent drops the oldest
    /// turns first. Zero keeps no transcript.
    #[serde(default = "default_window")]
    pub window: u32,
    /// Take a checkpoint after this many ops in one run. `None` leaves the
    /// decision to the history size.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ops_per_run: Option<u64>,
    /// The heartbeat of each agent of the kind (issue #2266).
    /// `Control::SetHeartbeat` overrides it for one agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat: Option<AgentHeartbeat>,
    /// The follow-up settings. With settings, the model gets the
    /// `schedule_followup` tool, and a booked follow-up is a wake op.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub followups: Option<Followups>,
    /// The harness model of the agents of the kind (issue #2271). `None` is
    /// [`DEFAULT_MODEL`](crate::DEFAULT_MODEL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The most delegations of one model turn that run at the same time
    /// (issue #2270). See [`AgentTask::parallel_children`].
    #[serde(default, skip_serializing_if = "crate::types::is_zero")]
    pub parallel_children: u32,
    /// The mesh of the agents of the kind (issue #2272).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mesh: Option<String>,
    /// Stream the text of each model turn (issue #2268). See
    /// [`AgentTask::stream`].
    #[serde(default, skip_serializing_if = "crate::types::is_false")]
    pub stream: bool,
    /// Give each agent of the kind a persistent workspace (issue #2274).
    /// Install a store with `AgentHarness::workspace`.
    #[serde(default, skip_serializing_if = "crate::types::is_false")]
    pub workspace: bool,
    /// The context reset setting of each op (issue #2453). The agent keeps
    /// its notes across ops and across the window. See
    /// [`context_reset`](crate::context_reset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_reset: Option<ContextReset>,
    /// The sweep tool setting of each op (issue #2716). See
    /// [`sweep_tool`](crate::sweep_tool).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sweep: Option<Box<crate::sweep_tool::SweepTool>>,
    /// The text that replaces the description of each named tool (issue
    /// #2373). See [`AgentTask::tool_guidance`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tool_guidance: BTreeMap<String, String>,
    /// The skills of the agents of the kind (issue #2373). See
    /// [`AgentTask::skills`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub skills: BTreeMap<String, SkillText>,
    /// The episode log of the agents of the kind (issue #2454). `None`
    /// keeps no episodes. It needs [`AgentMemory::Store`]. See
    /// [`episode`](crate::episode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub episodes: Option<EpisodeSettings>,
    /// The reversibility mode of the agents of the kind (issue #2989).
    /// `None` is `Off`. Phase 1 of issue #2972 first reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reversibility: Option<RevMode>,
    /// The operator waivers of the agents of the kind (issue #2981). No
    /// overlay, op or refine decision can set them. An op that is not
    /// `Off` takes the waivers of its source (issue #3001). A registered
    /// profile also lets the harness honour them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waivers: Vec<Waiver>,
}

const fn default_max_steps() -> u32 {
    DEFAULT_MAX_STEPS
}

const fn default_authorization_timeout() -> u64 {
    DEFAULT_AUTHORIZATION_TIMEOUT_SECS
}

const fn default_approval_timeout() -> u64 {
    DEFAULT_APPROVAL_TIMEOUT_SECS
}

const fn default_window() -> u32 {
    DEFAULT_WINDOW
}

impl AgentProfile {
    /// A profile for `kind` with the default bounds.
    #[must_use]
    pub fn new(kind: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            system: None,
            max_steps: DEFAULT_MAX_STEPS,
            max_total_tokens: None,
            max_output_tokens: None,
            approval_timeout_secs: DEFAULT_APPROVAL_TIMEOUT_SECS,
            authorization_timeout_secs: DEFAULT_AUTHORIZATION_TIMEOUT_SECS,
            max_request_bytes: None,
            read_only: false,
            deliver: false,
            memory: AgentMemory::None,
            mandate: None,
            tenant: None,
            loop_guard: LoopGuard::default(),
            window: DEFAULT_WINDOW,
            max_ops_per_run: None,
            heartbeat: None,
            followups: None,
            model: None,
            parallel_children: 0,
            mesh: None,
            stream: false,
            workspace: false,
            context_reset: None,
            sweep: None,
            tool_guidance: BTreeMap::new(),
            skills: BTreeMap::new(),
            episodes: None,
            reversibility: None,
            waivers: Vec::new(),
        }
    }

    /// Keep an episode log for each agent of the kind, and consolidate it
    /// into facts. See [`episode`](crate::episode).
    #[must_use]
    pub fn episodes(mut self, settings: EpisodeSettings) -> Self {
        self.episodes = Some(settings);
        self
    }

    /// Let the agents of the kind save notes and reset near the request
    /// cap.
    #[must_use]
    pub const fn context_reset(mut self, setting: ContextReset) -> Self {
        self.context_reset = Some(setting);
        self
    }

    /// Let the agents of the kind sweep a list of sources with the `sweep`
    /// tool. Each call spends at most the ceiling of `setting`.
    #[must_use]
    pub fn sweep(mut self, setting: crate::sweep_tool::SweepTool) -> Self {
        self.sweep = Some(Box::new(setting));
        self
    }

    /// Show `text` to the model in place of the description of `tool`.
    #[must_use]
    pub fn tool_guidance(mut self, tool: impl Into<String>, text: impl Into<String>) -> Self {
        self.tool_guidance.insert(tool.into(), text.into());
        self
    }

    /// Add the skill `name` to the agents of the kind.
    #[must_use]
    pub fn skill(mut self, name: impl Into<String>, text: SkillText) -> Self {
        self.skills.insert(name.into(), text);
        self
    }

    /// Give each agent of the kind a persistent workspace. See
    /// [`workspace`](crate::workspace).
    #[must_use]
    pub const fn workspace(mut self) -> Self {
        self.workspace = true;
        self
    }

    /// Stream the text of each model turn of the agents of the kind.
    #[must_use]
    pub const fn stream(mut self) -> Self {
        self.stream = true;
        self
    }

    /// Run up to `n` delegations of one model turn at the same time.
    #[must_use]
    pub const fn parallel_children(mut self, n: u32) -> Self {
        self.parallel_children = n;
        self
    }

    /// Run the agents of the kind on the harness model `name`.
    #[must_use]
    pub fn model(mut self, name: impl Into<String>) -> Self {
        self.model = Some(name.into());
        self
    }

    /// Give each agent of the kind a heartbeat.
    #[must_use]
    pub fn heartbeat(mut self, heartbeat: AgentHeartbeat) -> Self {
        self.heartbeat = Some(heartbeat);
        self
    }

    /// Let the agents of the kind book follow-ups.
    #[must_use]
    pub const fn followups(mut self, followups: Followups) -> Self {
        self.followups = Some(followups);
        self
    }

    /// Set the system prompt.
    #[must_use]
    pub fn system(mut self, system: impl Into<String>) -> Self {
        self.system = Some(system.into());
        self
    }

    /// Set the bound on tool rounds in one op.
    #[must_use]
    pub const fn max_steps(mut self, max_steps: u32) -> Self {
        self.max_steps = max_steps;
        self
    }

    /// Set the bound on provider-reported tokens in one op.
    #[must_use]
    pub const fn max_total_tokens(mut self, max: u32) -> Self {
        self.max_total_tokens = Some(max);
        self
    }

    /// Set how long a gated call waits for a decision.
    #[must_use]
    pub const fn approval_timeout(mut self, timeout: Duration) -> Self {
        self.approval_timeout_secs = AgentTask::new_timeout_secs(timeout);
        self
    }

    /// Set how long a call waits for the end user to connect an account
    /// (issue #2954).
    #[must_use]
    pub const fn authorization_timeout(mut self, timeout: Duration) -> Self {
        self.authorization_timeout_secs = AgentTask::new_timeout_secs(timeout);
        self
    }

    /// Refuse every tool call that writes or acts outside the app.
    #[must_use]
    pub const fn read_only(mut self) -> Self {
        self.read_only = true;
        self
    }

    /// Send each answer to the harness delivery.
    #[must_use]
    pub const fn deliver(mut self) -> Self {
        self.deliver = true;
        self
    }

    /// Keep memory in the `MemoryStore` of the harness.
    #[must_use]
    pub const fn memory(mut self, memory: AgentMemory) -> Self {
        self.memory = memory;
        self
    }

    /// Set the mandate of the agent.
    #[must_use]
    pub fn mandate(mut self, mandate: Mandate) -> Self {
        self.mandate = Some(mandate);
        self
    }

    /// Set the tenant that scopes the response cache.
    #[must_use]
    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    /// Set the bound on the transcript, in messages.
    #[must_use]
    pub const fn window(mut self, messages: u32) -> Self {
        self.window = messages;
        self
    }

    /// Take a checkpoint after `n` ops in one run.
    #[must_use]
    pub const fn max_ops_per_run(mut self, n: u64) -> Self {
        self.max_ops_per_run = Some(n);
        self
    }

    /// Put the agents of the kind in the mesh `mesh` (issue #2272).
    #[must_use]
    pub fn mesh(mut self, mesh: impl Into<String>) -> Self {
        self.mesh = Some(mesh.into());
        self
    }

    /// The memory scope of the agent `id`, when the profile keeps memory in a
    /// store.
    #[must_use]
    pub fn memory_scope(&self, id: &AgentId) -> Option<MemoryScope> {
        match self.memory {
            AgentMemory::None | AgentMemory::State => None,
            AgentMemory::Store => Some(MemoryScope::new(format!("agent:{id}"))),
        }
    }

    /// The task of one segment of the agent `id`.
    fn segment_task(&self, id: &AgentId, input: &str, mode: Mode<'_>) -> AgentTask {
        let mandate_read_only = self
            .mandate
            .as_ref()
            .is_some_and(|mandate| mandate.read_only);
        let (unattended, actions) = match mode {
            Mode::Attended(_) => (false, true),
            Mode::Heartbeat(beat) => (true, beat.allow_actions),
            Mode::Followup(_) => (
                true,
                self.followups
                    .is_some_and(|settings| settings.allow_actions),
            ),
            // The mandate of the message bounds a peer, not a read-only rule.
            Mode::Peer => (true, true),
        };
        let mut task = AgentTask::new(input).max_steps(self.max_steps);
        task.system.clone_from(&self.system);
        task.session_id = Some(SessionId::new(id.as_str()));
        task.max_total_tokens = self.max_total_tokens;
        task.max_output_tokens = self.max_output_tokens;
        task.approval_timeout_secs = self.approval_timeout_secs;
        task.authorization_timeout_secs = self.authorization_timeout_secs;
        if let Mode::Attended(principal) = mode {
            task.principal = principal.cloned();
        }
        task.max_request_bytes = self.max_request_bytes;
        task.deliver = self.deliver;
        task.memory_scope = self.memory_scope(id);
        task.loop_guard = self.loop_guard;
        task.read_only = self.read_only || mandate_read_only || !actions;
        task.unattended = unattended;
        task.tenant.clone_from(&self.tenant);
        task.mandate.clone_from(&self.mandate);
        task.followups = self.followups;
        task.model.clone_from(&self.model);
        task.parallel_children = self.parallel_children;
        task.mesh.clone_from(&self.mesh);
        task.memory_in_state = self.memory == AgentMemory::State;
        task.stream = self.stream;
        task.context_reset = self.context_reset;
        task.sweep.clone_from(&self.sweep);
        task.tool_guidance.clone_from(&self.tool_guidance);
        task.skills.clone_from(&self.skills);
        if self.workspace {
            task.workspace = Some(WorkspaceMount {
                scope: WorkspaceMount::agent_scope(id.as_str()),
                head: None,
                generation: 0,
            });
        }
        if let Mode::Heartbeat(beat) = mode {
            if beat.model.is_some() {
                task.model.clone_from(&beat.model);
            }
            // A tick never books a follow-up.
            task.followups = None;
            task.unattended_memory_writes = beat.allow_memory_writes;
            task.max_steps = beat.max_steps.unwrap_or(self.max_steps);
            task.max_total_tokens = beat.max_total_tokens.or(self.max_total_tokens);
        }
        if matches!(mode, Mode::Peer) {
            // A follow-up runs under the profile mandate, not the narrowed
            // mandate of the message. So a peer segment books none.
            task.followups = None;
        }
        task
    }
}

/// Set the gate fields of the segment task of an op (issue #3001).
///
/// Only an op that is not `Off` sets them, so an op with no opt-in keeps
/// its task bytes. A message from a person is attended. The task takes the
/// profile waivers whose sources hold the source of the op. So a peer
/// segment gets a waiver only when its sources hold `peer`.
fn gate_task(task: &mut AgentTask, waivers: &[Waiver], mode: Mode<'_>, rev: RevRun) {
    if rev.is_on() {
        task.attended = matches!(mode, Mode::Attended(_));
        task.waivers = segment_waivers(waivers, WaiverSource::from(mode.source()));
    }
}

/// Who started a segment.
#[derive(Debug, Clone, Copy)]
enum Mode<'a> {
    /// A message from a person, with the end user that it acts for, if
    /// any (issue #2954).
    Attended(Option<&'a Principal>),
    /// A heartbeat tick.
    Heartbeat(&'a AgentHeartbeat),
    /// A booked follow-up, with the seed of the unit that it continues
    /// (issue #3004). `None` is a missing seed.
    Followup(Option<UnitSeed>),
    /// A message from another agent. No person is present.
    Peer,
}

impl Mode<'_> {
    const fn source(self) -> ReportSource {
        match self {
            Self::Attended(_) => ReportSource::Run,
            Self::Heartbeat(_) => ReportSource::Heartbeat,
            Self::Followup(_) => ReportSource::Followup,
            Self::Peer => ReportSource::Peer,
        }
    }
}

/// The status of an agent.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
#[non_exhaustive]
pub enum AgentStatus {
    /// The agent takes work.
    #[default]
    Open,
    /// A person paused the agent. Work waits.
    Paused {
        /// Why, from the pause op.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// The mesh of the agent spent its budget (issue #2272). Work waits,
    /// and ticks are skipped, until the period ends.
    Parked {
        /// When the period ends, in epoch milliseconds.
        until_ms: i64,
    },
}

impl AgentStatus {
    /// The status of the inbox kernel.
    #[must_use]
    pub const fn inbox(&self) -> InboxStatus {
        match self {
            Self::Open => InboxStatus::Open,
            Self::Paused { .. } => InboxStatus::Paused,
            Self::Parked { .. } => InboxStatus::Parked,
        }
    }

    /// The status name for listing: `idle`, `paused` or `parked`. A
    /// running op lists as `running`, and an approval wait as
    /// `waiting_approval`.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Open => "idle",
            Self::Paused { .. } => "paused",
            Self::Parked { .. } => "parked",
        }
    }
}

/// The durable state of one agent.
///
/// Each op ends with a snapshot of it in history. A checkpoint carries it to
/// the next run. Add a field only with a default, so an older snapshot still
/// decodes.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct AgentState {
    /// A recorded id that names this life of the agent. A delete ends the
    /// life. Run ids start with it, so a new life never reuses a key.
    pub incarnation: String,
    /// Segments that ran. The next run id is `<incarnation>:s<segments>`.
    pub segments: u64,
    /// The conversation, oldest first, without the system prompt.
    pub transcript: Vec<ChatMessage>,
    /// The flow labels that the agent has exercised.
    pub flow_labels: BTreeSet<String>,
    /// Provider-reported tokens over the life of the agent.
    pub tokens_used: u64,
    /// Tool rounds over the life of the agent. Approval names hold it.
    pub rounds: u32,
    /// Whether the agent takes work.
    pub status: AgentStatus,
    /// Work that arrived while the agent was paused, oldest first.
    pub held: VecDeque<AgentOp>,
    /// Ops that failed.
    pub failures: u64,
    /// The error of the last failed op, cut to [`MAX_ERROR_BYTES`]. A
    /// refused operator clear of a demotion sets it too, with no failed op
    /// (issue #2996).
    pub last_error: Option<String>,
    /// How the last segment ended.
    pub last_stop: Option<AgentStop>,
    /// The answer of the last segment.
    pub last_answer: Option<String>,
    /// The steer messages that wait for their other half (issue #2265).
    pub steer: SteerBook,
    /// The last window that a model turn sent (issue #2264). The next op
    /// sends a delta on it when its window still starts with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent: Option<crate::transcript::Sent>,
    /// The heartbeat setting of this agent (issue #2266).
    pub heartbeat: HeartbeatSetting,
    /// When the next heartbeat tick is due, in epoch milliseconds.
    pub next_heartbeat_ms: Option<i64>,
    /// When the booked follow-up is due, in epoch milliseconds.
    pub followup_due_ms: Option<i64>,
    /// Follow-ups that ran since the last message from a person. The cap of
    /// `Followups::max_chain` holds it.
    pub chain: u32,
    /// Heartbeat ticks that ran, prechecked ones included.
    pub ticks: u64,
    /// When the last op ended, in epoch milliseconds.
    pub last_active_ms: Option<i64>,
    /// The number of the last peer message to each receiver, by workflow id.
    /// The peer catalog bounds the receivers.
    pub outbound_seq: BTreeMap<String, u64>,
    /// The applied peer messages of each sender.
    pub inbound: Inbound,
    /// The memory blocks, when the profile keeps memory in the state (issue
    /// #2273). Empty until the first op.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub memory: Vec<crate::memory::MemoryBlock>,
    /// The head of the workspace (issue #2274). `None` is an empty
    /// workspace.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace: Option<WorkspaceRef>,
    /// The flow labels of the run that last moved the workspace head. The
    /// files can hold what that run read, so they keep its labels.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub workspace_labels: BTreeSet<String>,
    /// The generation of the last segment or reset that mounted the
    /// workspace. Each one is above the last one and at least the recorded
    /// time. The first one of a life is above every key in the scope, read
    /// by the activity `agent_workspace_floor`.
    #[serde(skip_serializing_if = "is_zero")]
    pub workspace_generation: u64,
    /// The progress notes of the agent, with their labels (issue #2453).
    /// Each op shows them after its input, so `trim_window` never drops
    /// them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notes: Option<ProgressNotes>,
    /// The overlay version of the last op that read a profile (issue
    /// #2372). `None` is the bare profile.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_version: Option<overlay_store::OverlayVersion>,
    /// The counts of the last episode reset (issue #2454). `harvest agents
    /// erase` reads them from the final state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub episode_reset: Option<EpisodeReset>,
    /// The lessons of the kind that the last memory reset removed. A lesson
    /// goes when a run of the agent is one of its sources. `harvest agents
    /// erase` reads the count from the final state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lessons_removed: Option<u64>,
    /// The memory entries that the last memory reset removed. `None` when
    /// the agent has no memory scope. `harvest agents erase` reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_entries_erased: Option<u64>,
    /// The transcript windows of the agent that the last memory reset
    /// removed. `None` when the store cannot erase by session. `harvest
    /// agents erase` reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcripts_erased: Option<u64>,
    /// The episode appends since the last pass that the agent ran (issue
    /// #2454). `ConsolidationTrigger::Every` reads it.
    #[serde(skip_serializing_if = "is_zero_u32")]
    pub appends_since_pass: u32,
    /// The unit that the booked follow-up continues (issue #2989). A
    /// booking of an op that is not `Off` writes it, and the follow-up op
    /// takes it (issue #3004). A missing seed starts the follow-up
    /// `Committed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub followup_unit: Option<UnitSeed>,
    /// The demotion of each tool that lied about its class, by the tool
    /// key of a waiver (issue #2989). It crosses units, ops and
    /// continue-as-new. A violation adds to an entry, and only an operator
    /// clear ends a demotion (issue #3005). A clear keeps the entry. An op that is `Off` neither reads
    /// nor writes it.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub demoted: BTreeMap<String, Demotion>,
    /// The cumulative count of violations of the agent (issue #2989). It
    /// saturates. It crosses units, ops and continue-as-new.
    #[serde(skip_serializing_if = "is_zero_u32")]
    pub violations: u32,
    /// The operator clears of a demotion that wait for an op whose mode is
    /// not `Off` (issue #3005). Each op drains the clear signal into this
    /// list. A run does not pass a signal that it read to the next run at
    /// continue-as-new, so the list carries it. Each entry is the payload
    /// as it arrived.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub pending_clears: Vec<serde_json::Value>,
    /// The cumulative reversibility counters of this life of the agent
    /// (issue #2989). `None` until the first op whose effective mode is not
    /// `Off`. It never holds the mode. The box keeps the state small.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reversibility: Option<Box<RevCounters>>,
    /// The pending state of each tool with an unresolved outcome, by tool
    /// name (issue #3025). An op under `Enforce` that passed the phase 2
    /// patch reads it at its start and writes it back at its end. Any other
    /// op keeps it as it was. It crosses ops and continue-as-new, and no
    /// control op clears it. Only an answer on a `tool_reconcile` signal
    /// lifts an entry.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub unresolved: crate::reversibility::Unresolveds,
    /// The undo signal names of the workspace tokens whose window ended
    /// (issue #3043). The `retain` at the end of an op ends the window of
    /// each open workspace token of the op. An op that passed the phase 3
    /// patch reads these names, and answers an undo of one with
    /// `Expired`. It crosses ops and continue-as-new. A full list drops its
    /// oldest name.
    #[serde(skip_serializing_if = "VecDeque::is_empty")]
    pub expired_undos: VecDeque<String>,
    /// Set by a good `Control::ReloadProfile`. The entity loop clears it and
    /// takes a checkpoint after the op, so no snapshot holds it.
    #[serde(skip)]
    pub(crate) reload_requested: bool,
    /// The readbacks that the segments of the op in flight queued. The op
    /// runs them after its reply and its delivery, so no snapshot holds
    /// them.
    #[serde(skip)]
    pub(crate) due_readbacks: DueReadbacks,
    /// The messages of the window in `sent`, in memory only. The prefix
    /// check of the next op reads them. No snapshot holds them, so a new run
    /// starts with none.
    #[serde(skip)]
    pub(crate) kept_window: Option<Arc<KeptWindow>>,
}

/// Whether `value` is 0. A serde skip predicate.
#[allow(clippy::trivially_copy_pass_by_ref)]
pub(crate) const fn is_zero(value: &u64) -> bool {
    *value == 0
}

#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

/// The next workspace generation after `last`, at the recorded time
/// `now_ms`.
///
/// It is above `last`, so it grows within one life of the agent. It is at
/// least the time. A new life also starts above the store floor, see
/// `AgentRun::workspace_floor`.
fn next_generation(last: u64, now_ms: i64) -> u64 {
    last.saturating_add(1)
        .max(u64::try_from(now_ms).unwrap_or(0))
}

impl AgentState {
    /// The heartbeat that applies to this agent under `profile`.
    #[must_use]
    pub fn effective_heartbeat<'a>(
        &'a self,
        profile: Option<&'a AgentProfile>,
    ) -> Option<&'a AgentHeartbeat> {
        match &self.heartbeat {
            HeartbeatSetting::Profile => profile.and_then(|profile| profile.heartbeat.as_ref()),
            HeartbeatSetting::Off => None,
            HeartbeatSetting::Custom { heartbeat } => Some(heartbeat),
        }
    }

    /// The next wake of this agent: its time in epoch milliseconds and its
    /// op. A paused agent has none.
    #[must_use]
    pub fn next_wake(&self, profile: Option<&AgentProfile>) -> Option<(i64, AgentOp)> {
        if let AgentStatus::Parked { until_ms } = self.status {
            return Some((until_ms, AgentOp::Unpark));
        }
        if self.status != AgentStatus::Open {
            return None;
        }
        let beat = self
            .next_heartbeat_ms
            .filter(|_| self.effective_heartbeat(profile).is_some())
            .map(|at| (at, AgentOp::HeartbeatTick));
        let followup = self.followup_due_ms.map(|at| (at, AgentOp::FollowupDue));
        // At equal times the heartbeat goes first.
        [beat, followup]
            .into_iter()
            .flatten()
            .min_by_key(|(at, _)| *at)
    }
}

/// A durable agent: its address and the ops it takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Agent {
    id: AgentId,
}

impl Agent {
    /// The agent with the address `id`.
    #[must_use]
    pub const fn new(id: AgentId) -> Self {
        Self { id }
    }

    /// The address of the agent. It is the workflow id.
    #[must_use]
    pub const fn id(&self) -> &AgentId {
        &self.id
    }

    /// The signal payload that sends `op`.
    #[must_use]
    pub fn payload(op: &AgentOp) -> serde_json::Value {
        serde_json::json!(EntityMessage::op(op))
    }

    /// The signal payload that deletes the agent.
    #[must_use]
    pub fn delete_payload() -> serde_json::Value {
        serde_json::json!(EntityMessage::<AgentOp>::delete())
    }

    /// The extra signal that goes before `op`, if its urgency needs one.
    ///
    /// Send the signal first, then the op. A [`Urgency::Steer`] message with
    /// no id needs no signal: it runs as a queued message. So does a steer
    /// message with a strategy, because its draws cannot join a running op.
    #[must_use]
    pub fn urgency_signal(op: &AgentOp) -> Option<(&'static str, serde_json::Value)> {
        let AgentOp::UserMessage(message) = op else {
            return None;
        };
        match (message.urgency, &message.message_id) {
            (Urgency::Steer, Some(id)) if message.sample.is_none() => Some((
                STEER_SIGNAL,
                serde_json::json!(Steer {
                    text: message.text.clone(),
                    message_id: id.clone(),
                    principal: message.principal.clone(),
                }),
            )),
            (Urgency::Interrupt, id) => Some((
                INTERRUPT_SIGNAL,
                serde_json::json!(Interrupt {
                    message_id: id.clone(),
                }),
            )),
            _ => None,
        }
    }
}

/// The state after one segment, with the stop and the answer of a segment
/// that completed. `Err` is a refusal of a peer message.
type SegmentEnd = (AgentState, Result<Option<(AgentStop, String)>, Refusal>);

/// Handle one op of `run`.
///
/// The handler closure returns this future, not the future of
/// [`AgentRun::handle`]. harvest-verify reads a future type that names a
/// lifetime, as `AgentRun<'_>` does, as one that can write through its
/// fields. The handler closure returns this future unboxed, so harvest-verify
/// can follow it. The entity loop puts it on the heap (issue #2752).
async fn handle_op(
    run: &AgentRun<'_>,
    state: AgentState,
    op: AgentOp,
) -> Result<AgentState, String> {
    run.handle(state, op).await
}

/// The parts of one run that every op reads.
struct AgentRun<'a> {
    ctx: &'a WorkflowContext,
    /// The agent id, or why the workflow id is not one.
    id: Result<AgentId, String>,
    /// The profile of the kind, or why there is none.
    profile: Result<AgentProfile, String>,
    /// Whether the run read reports an overlay store. Each op then reads its
    /// overlay (issue #2372).
    overlays: bool,
    /// The mandate and the peers of the agent, when the profile has a mandate.
    member: Option<Member>,
}

/// Read the profile of `id` and discover its peers, through recorded
/// activities.
///
/// A failed read or a failed discovery gives an `Err` profile. Each work op
/// of the run then fails with a named error. The run and its carried state
/// stay, so the next run or a reload reads again.
async fn load_run(ctx: &WorkflowContext, id: Result<AgentId, String>) -> AgentRun<'_> {
    let read = match &id {
        Ok(id) => lookup_profile(ctx, id).await.unwrap_or_else(Err),
        Err(err) => Err(err.clone()),
    };
    let overlays = read.as_ref().is_ok_and(|read| read.overlay_store);
    let mut profile = read.map(|read| read.profile);
    let member = match &profile {
        Ok(AgentProfile {
            mandate: Some(mandate),
            ..
        }) if mandate.validate().is_ok() => match discover(ctx, mandate).await {
            Ok(member) => Some(member),
            Err(err) => {
                profile = Err(format!("the peer discovery failed: {err}"));
                None
            }
        },
        _ => None,
    };
    AgentRun {
        ctx,
        id,
        profile,
        overlays,
        member,
    }
}

/// [`load_run`] on the heap.
///
/// It makes its future in its own frame, as [`autumn_harvest::frame`]
/// explains (issue #2752). The future names a lifetime, so a closure future
/// would be a harvest-verify boundary. A named function is not.
#[inline(never)]
fn boxed_load_run(
    ctx: &WorkflowContext,
    id: Result<AgentId, String>,
) -> Pin<Box<impl Future<Output = AgentRun<'_>>>> {
    Box::pin(load_run(ctx, id))
}

/// The entity loop of [`agent`], before it runs.
///
/// Each builder call moves the entity, and so its state. This frame ends
/// before the first poll, so the moves add nothing to the frame of the
/// workflow in a debug build (issue #2752).
#[inline(never)]
fn agent_entity(
    ctx: &WorkflowContext,
    input: serde_json::Value,
    max_ops: Option<u64>,
) -> Entity<'_, AgentState> {
    let mut entity = Entity::<AgentState>::from_input(ctx, input);
    if let Some(n) = max_ops {
        entity = entity.max_ops_per_run(n);
    }
    // A replay decodes the state after each op from its snapshot.
    entity.carry_unrecorded(|from: &mut AgentState, to: &mut AgentState| {
        to.kept_window = from.kept_window.take();
    });
    entity
}

/// The durable agent workflow. The workflow id is the [`AgentId`].
///
/// Each op runs one segment of the agent loop. See the [module
/// docs](self).
///
/// # Errors
///
/// Returns an engine error of the entity loop, for example a cancel.
#[workflow]
pub async fn agent(ctx: &WorkflowContext, input: serde_json::Value) -> Result<AgentState, String> {
    // `format!` and not `to_string`: harvest-verify trusts `format`, but not
    // the blanket `ToString` impl on a type of this crate.
    let id = AgentId::parse(ctx.workflow_id()).map_err(|err| format!("{err}"));
    let run = boxed_load_run(ctx, id).await;
    let max_ops = run
        .profile
        .as_ref()
        .ok()
        .and_then(|profile| profile.max_ops_per_run);
    let entity = agent_entity(ctx, input, max_ops);
    let profile = run.profile.as_ref().ok();
    // A good `Control::ReloadProfile` ends the run after its op. The next
    // run then reads the profile at its start.
    entity
        .run_with_wakes_and_checkpoints(
            |state, op: AgentOp| handle_op(&run, state, op),
            |state: &AgentState| {
                let (at, op) = state.next_wake(profile)?;
                Some(Wake::new(wake_time(at)?, op))
            },
            |state: &mut AgentState| std::mem::take(&mut state.reload_requested),
        )
        .await
        .map_err(|err| err.to_string())
}

/// The first millisecond that `chrono` could hold, in the year -262143.
const CHRONO_MIN_MS: i64 = -8_334_601_315_200_000;

/// The last millisecond that `chrono` could hold, in the year 262142.
const CHRONO_MAX_MS: i64 = 8_210_266_876_799_999;

/// The time of a wake at `at_ms` epoch milliseconds.
///
/// Replay calls the wake hook again, so the hook must give a wake for each
/// time that `chrono` gave one. A recorded run then keeps its clock reads
/// and timers. `chrono` gave `None` outside its own range. Inside that
/// range, a time past the range of jiff clamps to its first or last instant.
fn wake_time(at_ms: i64) -> Option<Timestamp> {
    (CHRONO_MIN_MS..=CHRONO_MAX_MS)
        .contains(&at_ms)
        .then(|| autumn_harvest::time::from_millisecond_clamped(at_ms))
}

/// Book the next heartbeat of `profile`. See [`wake::next_heartbeat`].
fn schedule(state: &mut AgentState, profile: Option<&AgentProfile>, now: i64, ticked: bool) {
    let every = state
        .effective_heartbeat(profile)
        .map(AgentHeartbeat::every_ms);
    state.next_heartbeat_ms = wake::next_heartbeat(state.next_heartbeat_ms, every, now, ticked);
}

/// Read the profile of the kind of `id` through the recorded activity.
async fn lookup_profile(
    ctx: &WorkflowContext,
    id: &AgentId,
) -> Result<Result<ProfileRead, String>, String> {
    let found: Option<ProfileRead> = ctx
        .execute_activity(&agent_profile_info(), id.kind().to_owned())
        .await
        .map_err(|err| err.to_string())?;
    Ok(found.ok_or_else(|| format!("no agent profile for the kind {:?}", id.kind())))
}

impl AgentRun<'_> {
    /// Apply one op to `state`.
    ///
    /// The handler never returns `Err` for a failed segment. A failed op is a
    /// count and an error text in the state, so its labels and its tokens
    /// stay.
    async fn handle(&self, mut state: AgentState, op: AgentOp) -> Result<AgentState, String> {
        if state.incarnation.is_empty() {
            state.incarnation = self.ctx.new_uuid().to_string();
        }
        // An operator clear waits in the state for the next op that is not
        // `Off`, so the checkpoint after this op keeps it (issue #3005).
        match self.ctx.drain_signals_raw(SIGNAL_DEMOTION_CLEAR) {
            Ok(clears) => state.pending_clears.extend(clears),
            Err(err) => fail(&mut state, &err.to_string()),
        }
        // A reconcile answer folds into the state at each op, whatever the
        // op does. The checkpoint after this op then keeps it, because a
        // run passes no signal that it read to the next run.
        if let Err(err) = crate::workflow::drain_all_answers(self.ctx, &mut state.unresolved) {
            fail(&mut state, &err);
        }
        // One recorded clock read per op. Replay reads the same time.
        let now = self.ctx.system_now().as_millisecond();
        self.publish(&state, self.profile.as_ref().ok(), "running", now);
        let mut ticked = false;
        let mut reload = None;
        match admit(state.status.inbox(), op.class()) {
            Admit::Apply => match op {
                AgentOp::Control(Control::ReloadProfile) => {
                    reload = Some(self.boxed_reload_read().await);
                }
                AgentOp::Control(control) => state = self.boxed_control(state, control).await,
                AgentOp::Unpark => state = self.boxed_unpark(state).await,
                _ => {}
            },
            Admit::Hold => {
                if let Some(AgentOp::PeerMessage(envelope)) = hold(&mut state, op) {
                    self.refuse_held(&state, &envelope).await;
                }
            }
            Admit::Run => {
                ticked = matches!(op, AgentOp::HeartbeatTick);
                state = self.boxed_work(state, op).await;
            }
            Admit::Skip => {}
        }
        // The readbacks wait after the reply and the delivery of the op, so
        // no sender waits on them. The snapshot of the state comes after
        // them.
        let due = std::mem::take(&mut state.due_readbacks);
        if let Err(err) = Box::pin(readbacks(self.ctx, &due)).await {
            fail(&mut state, &err);
        }
        // A tick books the next tick from its own end. A tick that runs
        // longer than the interval then never makes the next one due at
        // once, so waiting ops run first.
        let booked_at = if ticked {
            self.ctx.system_now().as_millisecond()
        } else {
            now
        };
        // A good reload reads as the next run does. Its profile books the
        // heartbeat and sets the search attributes of this op. A failed
        // reload keeps the run profile, and the run goes on.
        let mut profile = self.profile.as_ref().ok();
        if let Some(read) = &reload {
            let read = read.as_deref().map(Some).map_err(String::as_str);
            let (next, error) = reloaded(profile, read);
            if let Some(err) = error {
                fail(&mut state, &format!("the profile reload failed: {err}"));
            } else {
                state.reload_requested = true;
                // A new interval books a new tick, as `SetHeartbeat` does.
                let every = |profile| {
                    state
                        .effective_heartbeat(profile)
                        .map(AgentHeartbeat::every_ms)
                };
                if every(profile) != every(next) {
                    state.next_heartbeat_ms = None;
                }
            }
            profile = next;
        }
        schedule(&mut state, profile, booked_at, ticked);
        state.last_active_ms = Some(now);
        self.publish(&state, profile, state.status.name(), now);
        Ok(state)
    }

    /// Read the profile of the kind again, as the next run reads it. A
    /// failed read or a failed peer discovery gives the error.
    async fn reload_read(&self) -> Result<Box<AgentProfile>, String> {
        load_run(self.ctx, self.id.clone())
            .await
            .profile
            .map(Box::new)
    }

    /// [`reload_read`](Self::reload_read) on the heap.
    ///
    /// Each `boxed_` function makes its future in its own frame, as
    /// [`autumn_harvest::frame`] explains (issue #2752). Each future names a
    /// lifetime, so a closure future would be a harvest-verify boundary.
    #[inline(never)]
    fn boxed_reload_read(
        &self,
    ) -> Pin<Box<impl Future<Output = Result<Box<AgentProfile>, String>> + '_>> {
        Box::pin(self.reload_read())
    }

    /// [`work`](Self::work) on the heap.
    #[inline(never)]
    fn boxed_work(
        &self,
        state: AgentState,
        op: AgentOp,
    ) -> Pin<Box<impl Future<Output = AgentState> + '_>> {
        Box::pin(self.work(state, op))
    }

    /// [`control`](Self::control) on the heap.
    #[inline(never)]
    fn boxed_control(
        &self,
        state: AgentState,
        control: Control,
    ) -> Pin<Box<impl Future<Output = AgentState> + '_>> {
        Box::pin(self.control(state, control))
    }

    /// [`unpark`](Self::unpark) on the heap.
    #[inline(never)]
    fn boxed_unpark(&self, state: AgentState) -> Pin<Box<impl Future<Output = AgentState> + '_>> {
        Box::pin(self.unpark(state))
    }

    /// [`sampled`](Self::sampled) on the heap.
    #[inline(never)]
    fn boxed_sampled<'s>(
        &'s self,
        state: AgentState,
        input: &'s str,
        sample: &'s OpSample,
        mode: Mode<'s>,
        peer: Option<PeerSegment<'s>>,
    ) -> Pin<Box<impl Future<Output = SegmentEnd> + 's>> {
        Box::pin(self.sampled(state, input, sample, mode, peer))
    }

    /// [`run_segment_as`](Self::run_segment_as) on the heap.
    #[inline(never)]
    fn boxed_run_segment_as<'s>(
        &'s self,
        state: AgentState,
        input: &'s str,
        mode: Mode<'s>,
        peer: Option<PeerSegment<'s>>,
    ) -> Pin<Box<impl Future<Output = SegmentEnd> + 's>> {
        Box::pin(self.run_segment_as(state, input, mode, peer))
    }

    /// [`peer_message`](Self::peer_message) on the heap.
    #[inline(never)]
    fn boxed_peer_message(
        &self,
        state: AgentState,
        envelope: PeerEnvelope,
    ) -> Pin<Box<impl Future<Output = AgentState> + '_>> {
        Box::pin(self.peer_message(state, envelope))
    }

    /// [`tick`](Self::tick) on the heap.
    #[inline(never)]
    fn boxed_tick(&self, state: AgentState) -> Pin<Box<impl Future<Output = AgentState> + '_>> {
        Box::pin(self.tick(state))
    }

    /// The profile of one op and its overlay version (issue #2372).
    ///
    /// With no overlay store, it is the run profile, with no version. Else
    /// the op reads the active overlay through the recorded activity
    /// `agent_profile_overlay`. The activity applies it to the run profile.
    /// The op then takes the overlay fields of the read.
    async fn op_profile(&self) -> Result<(AgentProfile, Option<OverlayVersion>), String> {
        let (id, profile) = match (&self.id, &self.profile) {
            (Ok(id), Ok(profile)) => (id, profile),
            (Err(err), _) | (_, Err(err)) => return Err(err.clone()),
        };
        if !self.overlays {
            return Ok((profile.clone(), None));
        }
        let request = OverlayRead {
            kind: id.kind().to_owned(),
            profile: profile.clone(),
            version: None,
        };
        let read: ProfileRead = self
            .ctx
            .execute_activity(&agent_profile_overlay_info(), request)
            .await
            .map_err(|err| err.to_string())?;
        let op = match read.overlay_version {
            Some(_) => overlaid(profile, &read.profile),
            None => profile.clone(),
        };
        Ok((op, read.overlay_version))
    }

    /// Upsert the search attributes of the agent (issue #2267).
    ///
    /// A list query filters on them, for example by status and next wake.
    /// The upsert appends no event, so replay does not change.
    fn publish(&self, state: &AgentState, profile: Option<&AgentProfile>, status: &str, now: i64) {
        let wake = state.next_wake(profile);
        let reason = wake.as_ref().map(|(_, op)| match op {
            AgentOp::FollowupDue => "followup",
            _ => "heartbeat",
        });
        let kind = self.id.as_ref().ok().map(AgentId::kind);
        let tenant = profile.and_then(|profile| profile.tenant.clone());
        let attrs = [
            ("agent_kind", kind.map(|kind| serde_json::json!(kind))),
            ("agent_status", Some(serde_json::json!(status))),
            ("agent_last_active_at", Some(serde_json::json!(now))),
            (
                "agent_next_wake_at",
                wake.map(|(at, _)| serde_json::json!(at)),
            ),
            (
                "agent_wake_reason",
                reason.map(|reason| serde_json::json!(reason)),
            ),
            (
                "agent_tenant",
                tenant.map(|tenant| serde_json::json!(tenant)),
            ),
            (
                "agent_tokens_used",
                Some(serde_json::json!(state.tokens_used)),
            ),
            (
                crate::mesh_control::MESH_ATTR,
                profile
                    .and_then(|profile| profile.mesh.as_ref())
                    .map(|mesh| serde_json::json!(mesh)),
            ),
            (
                PROFILE_VERSION_ATTR,
                state
                    .profile_version
                    .map(|version| serde_json::json!(format!("{version}"))),
            ),
            // Each op sets it again from the state, so each run after a
            // continue-as-new carries it while an entry stays (issue #3026).
            (
                crate::reversibility::UNKNOWN_OUTCOME_ATTR,
                crate::reversibility::pending::marker(&state.unresolved),
            ),
        ];
        if let Err(err) = self
            .ctx
            .upsert_search_attrs(attrs.map(|(key, value)| (key.to_owned(), value)))
        {
            tracing::warn!(error = %err, "the agent search attributes were not set");
        }
    }

    async fn control(&self, mut state: AgentState, control: Control) -> AgentState {
        match control {
            Control::Pause { reason } => state.status = AgentStatus::Paused { reason },
            Control::Resume => {
                state.status = AgentStatus::Open;
                state = self.run_held(state).await;
            }
            Control::SetHeartbeat { setting } => {
                state.heartbeat = match setting {
                    HeartbeatSetting::Custom { heartbeat } => HeartbeatSetting::Custom {
                        heartbeat: heartbeat.narrowed(self.profile.as_ref().ok()),
                    },
                    other => other,
                };
                // The next op end books the first tick of the new setting.
                state.next_heartbeat_ms = None;
            }
            Control::ResetMemory => {
                state.memory.clear();
                state.appends_since_pass = 0;
                // The episodes go first. The reset counts the facts that the
                // memory still holds, and the memory reset removes them.
                if self.ctx.patched(EPISODE_RESET_PATCH) {
                    match self.reset_episodes().await {
                        Ok(reset) => state.episode_reset = reset,
                        Err(err) => {
                            // Old counts would claim a clear that failed.
                            state.episode_reset = None;
                            fail(&mut state, &err);
                        }
                    }
                }
                if self.ctx.patched(LESSON_ERASE_PATCH) {
                    match self.erase_lessons().await {
                        Ok(removed) => state.lessons_removed = removed,
                        Err(err) => {
                            state.lessons_removed = None;
                            fail(&mut state, &err);
                        }
                    }
                }
                if self.ctx.patched(STORE_COUNTS_PATCH) {
                    match self.erase_memory().await {
                        Ok(erased) => state.memory_entries_erased = erased,
                        Err(err) => {
                            state.memory_entries_erased = None;
                            fail(&mut state, &err);
                        }
                    }
                    match self.erase_transcripts().await {
                        Ok(erased) => state.transcripts_erased = erased,
                        Err(err) => {
                            state.transcripts_erased = None;
                            fail(&mut state, &err);
                        }
                    }
                } else if let Err(err) = self.reset_memory().await {
                    fail(&mut state, &err);
                }
            }
            Control::ResetWorkspace => {
                state.workspace = None;
                state.workspace_labels.clear();
                if let Err(err) = self.reset_workspace(&mut state).await {
                    fail(&mut state, &err);
                }
            }
            // `handle` takes this op before `control`, so this arm never runs.
            Control::ReloadProfile => {}
            Control::ClearTranscript => {
                state.transcript.clear();
                // The notes stand in for dropped turns, so they go too.
                state.notes = None;
                // The transcript took its taint with it. A memory note keeps
                // its own labels, and the next op reads a store note again
                // (issue #2272). The workspace files keep theirs too.
                state.flow_labels = crate::memory::snapshot_labels(&state.memory);
                state
                    .flow_labels
                    .extend(state.workspace_labels.iter().cloned());
            }
        }
        state
    }

    /// Open a parked agent when its period ends, and run the held work.
    async fn unpark(&self, mut state: AgentState) -> AgentState {
        if matches!(state.status, AgentStatus::Parked { .. }) {
            state.status = AgentStatus::Open;
            state = self.run_held(state).await;
        }
        state
    }

    /// Run the held ops in order while the agent stays open.
    ///
    /// An op can park or pause the agent again. The rest then waits, first
    /// in line, so a spent budget never runs the same op in a loop.
    async fn run_held(&self, mut state: AgentState) -> AgentState {
        while state.status == AgentStatus::Open {
            let Some(op) = state.held.pop_front() else {
                break;
            };
            state = self.work(state, op).await;
        }
        state
    }

    /// Tell the sender of a peer message that the full held queue refused
    /// it, so the sender does not wait for its whole timeout.
    async fn refuse_held(&self, state: &AgentState, envelope: &PeerEnvelope) {
        if let Some(reply_to) = &envelope.reply_to {
            let reply = PeerReply {
                error: state.last_error.clone(),
                ..PeerReply::default()
            };
            self.reply(reply_to, reply).await;
        }
    }

    /// Clear the memory scope of the agent, when it has one.
    async fn reset_memory(&self) -> Result<(), String> {
        let (Ok(id), Ok(profile)) = (&self.id, &self.profile) else {
            return Ok(());
        };
        let Some(scope) = profile.memory_scope(id) else {
            return Ok(());
        };
        self.ctx
            .execute_activity(&agent_memory_reset_info(), scope)
            .await
            .map_err(|err| err.to_string())
    }

    /// Clear the memory scope of the agent, and count its entries. Returns
    /// `None` when the agent has no memory scope.
    ///
    /// The count step records the entries first, so a retried clear keeps
    /// the count. A failed count fails the reset after the clear.
    async fn erase_memory(&self) -> Result<Option<u64>, String> {
        let (Ok(id), Ok(profile)) = (&self.id, &self.profile) else {
            return Ok(None);
        };
        let Some(scope) = profile.memory_scope(id) else {
            return Ok(None);
        };
        // A failed count still clears, so a bad row never blocks an erase.
        let held: Result<u64, String> = self
            .ctx
            .execute_activity(&agent_memory_count_info(), scope.clone())
            .await
            .map_err(|err| err.to_string());
        let (): () = self
            .ctx
            .execute_activity(&agent_memory_reset_info(), scope)
            .await
            .map_err(|err| err.to_string())?;
        held.map(Some)
    }

    /// Delete the transcript windows of the agent, and count them. Each turn
    /// of the agent keeps its windows under the agent id as its session.
    /// Returns `None` when the store cannot count or cannot erase.
    ///
    /// The count step records the windows first, so a retried erase keeps
    /// the count.
    async fn erase_transcripts(&self) -> Result<Option<u64>, String> {
        let Ok(id) = &self.id else {
            return Ok(None);
        };
        let session = SessionId::new(id.as_str());
        let held: Option<u64> = self
            .ctx
            .execute_activity(&agent_transcript_count_info(), session.clone())
            .await
            .map_err(|err| err.to_string())?;
        let erased: Option<u64> = self
            .ctx
            .execute_activity(&agent_transcript_erase_info(), session)
            .await
            .map_err(|err| err.to_string())?;
        Ok(erased.and(held))
    }

    /// Remove each lesson of the kind that names the agent, and count them.
    /// Returns `None` when the harness has no memory store, or when the
    /// agent id does not parse.
    ///
    /// The match step records the lessons first, so a retried removal
    /// keeps the count.
    async fn erase_lessons(&self) -> Result<Option<u64>, String> {
        let Ok(id) = &self.id else {
            return Ok(None);
        };
        let agent = id.as_str().to_owned();
        let matched: Option<crate::refine::LessonMatch> = self
            .ctx
            .execute_activity(&crate::refine::agent_lesson_match_info(), agent.clone())
            .await
            .map_err(|err| format!("{err}"))?;
        let Some(matched) = matched else {
            return Ok(None);
        };
        let erase = crate::refine::LessonErase {
            agent,
            key: EditKey::new(format!("lessons:{}", self.ctx.new_uuid())),
            matched,
        };
        self.ctx
            .execute_activity(&crate::refine::agent_lesson_erase_info(), erase)
            .await
            .map_err(|err| format!("{err}"))
    }

    /// Clear the episode scope of the agent, and count what it held (issue
    /// #2454). It runs whatever the profile says, so an erase also reaches
    /// the episodes of a kind that turned the setting off. Returns `None`
    /// when the harness has no episode store.
    async fn reset_episodes(&self) -> Result<Option<EpisodeReset>, String> {
        let Ok(id) = &self.id else {
            return Ok(None);
        };
        let profile = self.profile.as_ref().ok();
        let erase = EpisodeResetRequest {
            scope: episode_scope(id),
            memory_scope: profile.and_then(|profile| profile.memory_scope(id)),
            key: EditKey::new(format!("reset:{}", self.ctx.new_uuid())),
            required: profile.is_some_and(|profile| profile.episodes.is_some()),
        };
        self.ctx
            .execute_activity(&agent_episode_reset_info(), erase)
            .await
            .map_err(|err| format!("{err}"))
    }

    /// Append the episode of one op that ended, and run a pass when the
    /// trigger is due (issue #2454).
    ///
    /// The key is the run id, so a retried append adds nothing. The time is
    /// a recorded clock read, so replay reads the same episode.
    async fn keep_episode(
        &self,
        state: &mut AgentState,
        run_id: &str,
        stop: AgentStop,
        answer: &str,
    ) {
        let (Ok(id), Ok(profile)) = (&self.id, &self.profile) else {
            return;
        };
        let Some(settings) = &profile.episodes else {
            return;
        };
        if profile.memory != AgentMemory::Store {
            fail(
                state,
                "episodes need AgentMemory::Store, because the facts go into the memory store",
            );
            return;
        }
        let at_ms = self.ctx.system_now().as_millisecond();
        let max_text = settings.max_text_bytes.map_or(usize::MAX, |bytes| {
            usize::try_from(bytes).unwrap_or(usize::MAX)
        });
        let append = EpisodeAppend {
            scope: episode_scope(id),
            key: EditKey::new(format!("episode:{run_id}")),
            episode: Episode {
                id: run_id.to_owned(),
                text: cut(answer, max_text),
                stop,
                at_ms,
                labels: state.flow_labels.clone(),
            },
            max_episodes: settings.max_episodes,
        };
        let appended: Appended = match self
            .ctx
            .execute_activity(&agent_episode_append_info(), append)
            .await
        {
            Ok(appended) => appended,
            Err(err) => {
                fail(state, &format!("{err}"));
                return;
            }
        };
        let ConsolidationTrigger::Every { episodes } = settings.trigger else {
            return;
        };
        // A full log keeps its pending count, so the trigger counts appends.
        state.appends_since_pass = state.appends_since_pass.saturating_add(1);
        let since = u64::from(state.appends_since_pass);
        if appended.pending == 0 || !crate::bounds::consolidation_due(since, episodes) {
            return;
        }
        // A failed pass also waits for `episodes` more appends.
        state.appends_since_pass = 0;
        let task = ConsolidateTask::new(id.clone());
        let pass: Result<ConsolidationReport, _> = self
            .ctx
            .spawn_child_workflow(&agent_consolidate_info(), task)
            .await;
        match pass {
            Ok(report) => {
                // The pass spends tokens for the agent.
                state.tokens_used = state
                    .tokens_used
                    .saturating_add(u64::from(report.usage.total()));
                if let Some(problem) = pass_problem(&report) {
                    fail(state, &problem);
                }
            }
            Err(err) => fail(state, &format!("the consolidation pass failed: {err}")),
        }
    }

    /// Delete every workspace snapshot of the agent (issue #2274).
    ///
    /// The reset takes a new generation and deletes each key below it. A
    /// later segment saves above it, so a late attempt of the reset never
    /// deletes a later head.
    async fn reset_workspace(&self, state: &mut AgentState) -> Result<(), String> {
        let Ok(id) = &self.id else {
            return Ok(());
        };
        let scope = WorkspaceMount::agent_scope(id.as_str());
        let generation = self.next_workspace_generation(state, &scope).await?;
        let mount = WorkspaceMount {
            scope,
            head: None,
            generation,
        };
        self.ctx
            .execute_activity(&agent_workspace_reset_info(), mount)
            .await
            .map(|_deleted: u64| ())
            .map_err(|err| err.to_string())
    }

    /// Mount `head` in the workspace of `task`, at the next workspace
    /// generation (issue #2274). A task with no workspace is left as it is.
    ///
    /// Each segment saves at a new generation, so retention never deletes a
    /// snapshot of a newer segment.
    async fn mount_workspace(
        &self,
        state: &mut AgentState,
        task: &mut AgentTask,
        head: Option<&WorkspaceRef>,
    ) -> Result<(), String> {
        let Some(mount) = task.workspace.as_mut() else {
            return Ok(());
        };
        mount.head = head.cloned();
        mount.generation = self.next_workspace_generation(state, &mount.scope).await?;
        Ok(())
    }

    /// Take the next workspace generation of the agent (issue #2274). The
    /// first one of a life is above the floor of `scope`.
    async fn next_workspace_generation(
        &self,
        state: &mut AgentState,
        scope: &str,
    ) -> Result<u64, String> {
        self.workspace_floor(state, scope).await?;
        let now = self.ctx.system_now().as_millisecond();
        state.workspace_generation = next_generation(state.workspace_generation, now);
        Ok(state.workspace_generation)
    }

    /// Lift the workspace generation of a new life above every key in
    /// `scope` (issue #2274).
    ///
    /// A life starts at generation 0. The recorded floor puts its first
    /// generation above the keys of an old life, whatever the clock of the
    /// worker reads. So a reset in the new life deletes those keys, and a
    /// late attempt of the old life deletes no key of the new one.
    async fn workspace_floor(&self, state: &mut AgentState, scope: &str) -> Result<(), String> {
        if state.workspace_generation > 0 {
            return Ok(());
        }
        let floor: u64 = self
            .ctx
            .execute_activity(&agent_workspace_floor_info(), scope.to_owned())
            .await
            .map_err(|err| err.to_string())?;
        state.workspace_generation = floor;
        Ok(())
    }

    /// Delete the workspace snapshots older than the head of the agent,
    /// stale ones included (issue #2274). A late attempt deletes no newer
    /// head, because a newer head has a newer generation.
    async fn retain_workspace(&self, state: &mut AgentState) {
        let Ok(id) = &self.id else {
            return;
        };
        let mount = WorkspaceMount {
            scope: WorkspaceMount::agent_scope(id.as_str()),
            head: state.workspace.clone(),
            generation: state.workspace_generation,
        };
        let retained: Result<u64, _> = self
            .ctx
            .execute_activity(&agent_workspace_retain_info(), mount)
            .await;
        if let Err(err) = retained {
            fail(state, &err.to_string());
        }
    }

    /// Run one work op as a segment.
    async fn work(&self, mut state: AgentState, op: AgentOp) -> AgentState {
        match op {
            AgentOp::UserMessage(message) => {
                if let Some(sample) = &message.sample {
                    // A person is present, so a new follow-up chain starts.
                    state.chain = 0;
                    let (mut state, outcome) = self
                        .boxed_sampled(
                            state,
                            &message.text,
                            sample,
                            Mode::Attended(message.principal.as_ref()),
                            None,
                        )
                        .await;
                    // A mesh budget refused each draw before it spent a
                    // token. The message waits for the next period, first in
                    // line.
                    if matches!(outcome, Ok(Some((AgentStop::BudgetExceeded, ref answer))) if answer.is_empty())
                        && matches!(state.status, AgentStatus::Parked { .. })
                    {
                        hold_first(&mut state, AgentOp::UserMessage(message));
                    }
                    return state;
                }
                if let (Urgency::Steer, Some(id)) = (message.urgency, message.message_id.clone()) {
                    // A running segment took the steer signal, so the op is done.
                    if SteerBook::take(&mut state.steer.steered, &id) {
                        return state;
                    }
                    // The op runs first. Its steer signal is then a no-op.
                    SteerBook::note(&mut state.steer.ran, id);
                }
                // A person is present, so a new follow-up chain starts.
                state.chain = 0;
                let rounds = state.rounds;
                let retry = message.clone();
                let mode = Mode::Attended(message.principal.as_ref());
                let mut state = self.segment(state, &message.text, mode).await;
                // A mesh budget refused the first turn, so no tool ran. The
                // message waits for the next period, first in line.
                if refused_untouched(&state, rounds) {
                    hold_first(&mut state, AgentOp::UserMessage(retry));
                }
                state
            }
            AgentOp::PeerMessage(envelope) => self.boxed_peer_message(state, envelope).await,
            AgentOp::HeartbeatTick => self.boxed_tick(state).await,
            AgentOp::FollowupDue => {
                if state.followup_due_ms.take().is_none() {
                    return state;
                }
                state.chain = state.chain.saturating_add(1);
                // The follow-up continues the unit that booked it, so it
                // takes the seed. An op that is `Off` reads none.
                let seed = state.followup_unit.take();
                self.segment(state, WAKE_MESSAGE, Mode::Followup(seed))
                    .await
            }
            AgentOp::Control(_) | AgentOp::Unpark => state,
        }
    }

    /// Handle one message from another agent (issue #2269).
    ///
    /// A duplicate is a no-op. The receiver runs under the meet of its own
    /// mandate and the inbound one, and starts with the labels of the sender.
    /// Its answer settles the promise of the sender.
    async fn peer_message(&self, mut state: AgentState, envelope: PeerEnvelope) -> AgentState {
        if !state.inbound.apply(&envelope.from, envelope.seq) {
            return state;
        }
        state
            .flow_labels
            .extend(envelope.flow_labels.iter().cloned());
        let accepted = match &self.id {
            Ok(id) => self.local_mandate(id).accept(&envelope.mandate),
            Err(_) => Err(Refusal::InvalidMandate),
        };
        let reply = match accepted {
            Err(refusal) => PeerReply {
                refusal: Some(refusal),
                flow_labels: state.flow_labels.clone(),
                ..PeerReply::default()
            },
            Ok(mandate) => {
                let member = self.member.as_ref().map_or_else(
                    || Member::bare(mandate.clone()),
                    |member| member.narrowed(mandate.clone()),
                );
                let input = format!(
                    "[A message from the agent {:?}]\n{}",
                    envelope.sender, envelope.text
                );
                let failures = state.failures;
                let before = state.tokens_used;
                // A cascade asks the model of each tier, never the model of
                // the profile. The core checks the tier models.
                let cascade = envelope.sample.as_ref().is_some_and(|sample| {
                    matches!(
                        sample.strategy,
                        crate::sampling::SampleStrategy::Cascade { .. }
                    )
                });
                let peer = PeerSegment {
                    member: &member,
                    waiting: &envelope.waiting,
                    own_model: !cascade,
                };
                let (next, outcome) = match &envelope.sample {
                    Some(sample) => {
                        self.boxed_sampled(state, &input, sample, Mode::Peer, Some(peer))
                            .await
                    }
                    None => {
                        self.boxed_run_segment_as(state, &input, Mode::Peer, Some(peer))
                            .await
                    }
                };
                state = next;
                match outcome {
                    Err(refusal) => PeerReply {
                        refusal: Some(refusal),
                        flow_labels: state.flow_labels.clone(),
                        ..PeerReply::default()
                    },
                    Ok(outcome) => {
                        // Only this segment answers. A failed segment sends
                        // no text, never the answer of an earlier op.
                        let (stop, answer) = outcome
                            .map_or((None, String::new()), |(stop, answer)| (Some(stop), answer));
                        PeerReply {
                            stop,
                            answer,
                            refusal: None,
                            error: (state.failures > failures)
                                .then(|| state.last_error.clone())
                                .flatten(),
                            flow_labels: state.flow_labels.clone(),
                            tokens: state.tokens_used.saturating_sub(before),
                        }
                    }
                }
            }
        };
        if let Some(reply_to) = &envelope.reply_to {
            self.reply(reply_to, reply).await;
        }
        state
    }

    /// The local root mandate of the agent `id`: its profile mandate, or a
    /// bare one named after its kind.
    fn local_mandate(&self, id: &AgentId) -> Mandate {
        self.profile
            .as_ref()
            .ok()
            .and_then(|profile| profile.mandate.clone())
            .unwrap_or_else(|| Mandate::new(id.kind()))
    }

    /// Settle the promise `reply_to` with `reply`. A sender that stopped
    /// waiting makes the settle fail. That is not an error of this agent.
    async fn reply(&self, reply_to: &str, reply: PeerReply) {
        let Ok(promise) = reply_to.parse::<autumn_harvest::durable_promise::PromiseId>() else {
            tracing::warn!("a peer message has a reply token that does not parse");
            return;
        };
        if let Err(err) = self.ctx.resolve_promise(&promise, reply).await {
            tracing::warn!(error = %err, "the sender of a peer message took no reply");
        }
    }

    /// Run one heartbeat tick.
    ///
    /// The op end books the next tick, also after a failed tick, so a tick
    /// never runs again at once.
    async fn tick(&self, mut state: AgentState) -> AgentState {
        let Some(beat) = state
            .effective_heartbeat(self.profile.as_ref().ok())
            .cloned()
        else {
            return state;
        };
        state.ticks = state.ticks.saturating_add(1);
        if beat.precheck {
            match self.precheck(&beat).await {
                Ok(true) => {}
                Ok(false) => return state,
                Err(err) => {
                    fail(&mut state, &err);
                    return state;
                }
            }
        }
        self.segment(state, &beat.prompt, Mode::Heartbeat(&beat))
            .await
    }

    /// Ask the harness precheck about one tick, through the recorded activity.
    async fn precheck(&self, beat: &AgentHeartbeat) -> Result<bool, String> {
        let mut probe = HeartbeatTask::new().prompt(beat.prompt.clone());
        if let Ok(id) = &self.id {
            probe = probe.session(SessionId::new(id.as_str()));
        }
        self.ctx
            .execute_activity(&crate::workflow::agent_precheck_info(), probe)
            .await
            .map_err(|err| err.to_string())
    }

    /// Run one segment with `input` and fold it into `state`.
    async fn segment(&self, state: AgentState, input: &str, mode: Mode<'_>) -> AgentState {
        self.boxed_run_segment_as(state, input, mode, None).await.0
    }

    /// Start one op (issues #2372 and #2997). It checks the run, drains the
    /// stale interrupts and reads the op profile. Then it reads the
    /// reversibility mode and builds the task of its segment.
    ///
    /// Without a store, the order is the old one. With a store, an
    /// interrupt that arrives during the read stops the op. The op profile
    /// drops on return, so the op future holds no profile across the
    /// segment.
    ///
    /// Each op reads the mode of the profile again. So an op that starts
    /// after the deploy tracks the mode. An op in flight at the deploy
    /// stays `Off`. The task carries the effective mode when it is not
    /// `Off`.
    ///
    /// `Err(Some)` is a refusal of a peer message. It changes no state,
    /// though with a store the drain and the op read are in history.
    /// `Err(None)` is a failed op, which `state` records.
    async fn open_op(
        &self,
        state: &mut AgentState,
        input: &str,
        mode: Mode<'_>,
        peer: Option<&PeerSegment<'_>>,
    ) -> Result<(AgentTask, RevRun), Option<Refusal>> {
        // The sender cannot see the model of this agent, so the receiver
        // checks it against the mandate that it accepts (issue #2271).
        // Without a store, the run profile names the model, so the check
        // comes first, as before the op read.
        let forbids = |model: Option<&str>| {
            peer.is_some_and(|peer| peer.own_model && !peer.member.mandate().allows_model(model))
        };
        if !self.overlays {
            let model = self.profile.as_ref().ok().and_then(|p| p.model.as_deref());
            if forbids(model) {
                return Err(Some(Refusal::ModelForbidden));
            }
        }
        let failed = |state: &mut AgentState, err: &str| {
            fail(state, err);
            None
        };
        let (id, profile) = match (&self.id, &self.profile) {
            (Ok(id), Ok(profile)) => (id, profile),
            (Err(err), _) | (_, Err(err)) => return Err(failed(state, err)),
        };
        if let Some(Err(err)) = profile.mandate.as_ref().map(Mandate::validate) {
            let reason = format!("the profile mandate is not valid: {err}");
            return Err(failed(state, &reason));
        }
        // An interrupt that arrived while no op ran is stale.
        if let Err(err) = self.ctx.drain_signals_raw(INTERRUPT_SIGNAL) {
            return Err(failed(state, &err.to_string()));
        }
        let (op, version) = match self.op_profile().await {
            Ok(read) => read,
            Err(err) => return Err(failed(state, &err)),
        };
        if self.overlays && forbids(op.model.as_deref()) {
            return Err(Some(Refusal::ModelForbidden));
        }
        // Only an op that runs moves the version. A failed read keeps it.
        state.profile_version = version;
        let rev = match read_mode(self.ctx, op.reversibility, || rev_ceiling(self.ctx), false) {
            Ok(rev) => rev,
            Err(err) => return Err(failed(state, &err)),
        };
        // An op that is not `Off` sets the counters, also when it fails
        // before its tree folds (issue #2998).
        if rev.is_on() {
            // The op start counts before its tree exists, so the op emits
            // it here (issue #3009).
            let mut opened = RevCounters::default();
            opened.add_start(rev.mode);
            // The operator clears apply before the tree reads the map
            // (issue #2996). A clear sent under `Off` waits.
            apply_clears(state, &mut opened);
            add_counters(&mut state.reversibility, &opened);
            metrics::emit(self.ctx, rev.mode, &opened);
        }
        let mut task = op.segment_task(id, input, mode);
        task.reversibility = rev.task_value();
        gate_task(&mut task, &op.waivers, mode, rev);
        Ok((task, rev))
    }

    /// Run one segment, as [`Self::segment`] does. A peer message passes
    /// its narrowed member and its waiting chain.
    ///
    /// It also returns the stop and the answer of a segment that completed.
    /// A peer message gets `Err` when the mandate of the message forbids the
    /// model of the op. See [`Self::open_op`].
    async fn run_segment_as(
        &self,
        mut state: AgentState,
        input: &str,
        mode: Mode<'_>,
        peer: Option<PeerSegment<'_>>,
    ) -> SegmentEnd {
        let (mut task, rev) = match self.open_op(&mut state, input, mode, peer.as_ref()).await {
            Ok(opened) => opened,
            Err(Some(refusal)) => return (state, Err(refusal)),
            Err(None) => return (state, Ok(None)),
        };
        // The tree and the window are run fields, so they read the run
        // profile. `open_op` found both parts.
        let (id, profile) = match (&self.id, &self.profile) {
            (Ok(id), Ok(profile)) => (id, profile),
            (Err(err), _) | (_, Err(err)) => {
                fail(&mut state, err);
                return (state, Ok(None));
            }
        };
        if let Some(peer) = &peer {
            let mandate = peer.member.mandate();
            task.mandate = Some(mandate.clone());
            // The inbound mandate can make the receiver read-only.
            task.read_only |= mandate.read_only;
        }
        let head = state.workspace.clone();
        if let Err(err) = self
            .mount_workspace(&mut state, &mut task, head.as_ref())
            .await
        {
            fail(&mut state, &err);
            return (state, Ok(None));
        }
        let run_id = format!("{}:s{}", state.incarnation, state.segments);
        state.segments = state.segments.saturating_add(1);
        let mut progress = Progress::new(run_id.clone(), state.transcript.clone());
        progress.final_turn_rules = true;
        // The agent workflow is newer than the delta form, so it needs no gate.
        progress.delta = task.transcript_delta;
        (progress.sent, progress.kept_window) = (state.sent.take(), state.kept_window.take());
        progress.chain = state.chain;
        // A steer counts as handled only when its segment keeps its turns.
        let (steered_before, rounds) = (state.steer.steered.clone(), state.rounds);
        progress.steer = Some(std::mem::take(&mut state.steer));
        progress.workspace.clone_from(&task.workspace);
        let waiting = peer
            .as_ref()
            .map_or_else(Vec::new, |peer| peer.waiting.to_vec());
        let op = (mode, rev);
        let mut tree = segment_tree(&mut state, id, profile, run_id.clone(), waiting, op);
        if task.memory_in_state {
            let access = memory_access(self.ctx, task.memory_writable());
            progress.memory = Some(open_memory(&mut state, &mut task, &mut tree, access));
        }
        open_notes(&mut task, &state, &mut progress, &mut tree);
        let run = Run {
            task: &task,
            agent: peer
                .as_ref()
                .map_or(self.member.as_ref(), |peer| Some(peer.member)),
            live: true,
        };
        let result = boxed_run_segment(self.ctx, run, &mut progress, &mut tree, input).await;
        // The fold drops the readback queue, so the op takes it first. A
        // failed op takes it too, because the agent lives on.
        let due = DueReadbacks::take(&mut tree, &run_id);
        state.due_readbacks.append(due);
        // The tree of the op ends here, a failed op included (issue #3009).
        metrics::emit(self.ctx, tree.mode.mode, &tree.rev);
        let seed = fold_segment(&mut state, &mut progress, tree);
        let refused = refused_untouched(&state, rounds);
        if state.workspace != head {
            self.retain_workspace(&mut state).await;
        }
        let (mut outcome, mut kept) = (None, false);
        match result {
            Ok(stop) => {
                let answer = progress.delivered_text(&progress.last_text).to_owned();
                // A silent tick leaves the conversation as it was. So does a
                // budget refusal: no model read the input. A requeued user
                // message appends it again when it runs.
                let silent = matches!(mode, Mode::Heartbeat(_)) && is_silent(&answer);
                kept = !silent && !refused;
                if kept {
                    keep_segment(&task, &mut state, &mut progress, profile.window);
                }
                state.last_stop = Some(stop);
                state.last_answer = Some(answer.clone());
                // A follow-up runs only after a completed segment.
                if let Some(planned) = progress.followup.take()
                    && stop == AgentStop::Completed
                {
                    self.book(&mut state, &planned, seed);
                }
                if task.deliver {
                    let sent = Sent {
                        source: mode.source(),
                        run_id: &run_id,
                        stop,
                        answer: &answer,
                    };
                    self.deliver(&mut state, &task, sent).await;
                }
                // An episode lasts past the op, as a memory note does. So
                // only a kept segment that may write memory appends one.
                if kept && task.memory_writable() {
                    self.keep_episode(&mut state, &run_id, stop, &answer).await;
                }
                outcome = Some((stop, answer));
            }
            Err(err) => fail(&mut state, &err),
        }
        // The segment ends, so this moves its messages out of `progress`.
        state.kept_window = progress.take_kept_window(state.sent.as_ref());
        if !kept {
            // The transcript dropped the steer text, so the steer op must
            // run as its own op later.
            state.steer.steered = steered_before;
        }
        (state, Ok(outcome))
    }

    /// Book the follow-up that a completed segment planned.
    ///
    /// Its delay counts from the segment end, so it is never due at once.
    /// The follow-up continues the unit of the op, so the booking writes
    /// `seed` over the seed of an earlier booking (issue #3004).
    fn book(&self, state: &mut AgentState, planned: &Planned, seed: Option<UnitSeed>) {
        let delay = i64::try_from(planned.delay_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
        let ended = self.ctx.system_now().as_millisecond();
        state.followup_due_ms = Some(ended.saturating_add(delay));
        state.followup_unit = seed;
    }

    /// Run one op with a strategy, and fold the selected draw into
    /// `state`.
    ///
    /// The op builds its task as a segment does. The task takes the
    /// transcript as its history, the labels of the agent, and the mandate
    /// of a peer message. The core of `agent_sample` then admits the draws
    /// under that mandate and under the policy of the kind, before any
    /// model call. A refusal or a failure keeps the transcript as it was.
    ///
    /// The selected draw gives the answer and the new transcript. The
    /// tokens and the labels of each draw go into the state, selected or
    /// not. A peer message gets `Err` for a refusal of its mandate.
    async fn sampled(
        &self,
        mut state: AgentState,
        input: &str,
        sample: &OpSample,
        mode: Mode<'_>,
        peer: Option<PeerSegment<'_>>,
    ) -> SegmentEnd {
        // A draw takes the mode from the task, so the op needs no tree.
        let (mut task, rev) = match self.open_op(&mut state, input, mode, peer.as_ref()).await {
            Ok(opened) => opened,
            Err(Some(refusal)) => return (state, Err(refusal)),
            Err(None) => return (state, Ok(None)),
        };
        let (id, profile) = match (&self.id, &self.profile) {
            (Ok(id), Ok(profile)) => (id, profile),
            (Err(err), _) | (_, Err(err)) => {
                fail(&mut state, err);
                return (state, Ok(None));
            }
        };
        let stream = task.stream;
        // A draw has no `memory` tool, so it reads the snapshot only. The
        // gate is asked only when the draw renders a snapshot. Otherwise the
        // access is not read.
        let access = if task.memory_in_state && !state.memory.is_empty() {
            memory_access(self.ctx, false)
        } else {
            None
        };
        draw_op_task(&mut task, &state, profile, peer.as_ref(), access);
        // Each draw carries the task in its input. A task over the input cap
        // would fail the spawn after the policy read, so it fails here.
        if crate::bounds::exceeds_bytes(&task, DEFAULT_MAX_WORKFLOW_INPUT_BYTES) {
            let reason = format!(
                "the transcript is too large for a strategy op: a draw input must fit {DEFAULT_MAX_WORKFLOW_INPUT_BYTES} bytes"
            );
            fail(&mut state, &reason);
            return (state, Ok(None));
        }
        // Under `Shadow` the batch of draws is one opaque step of the op
        // (issue #3008). An `Off` op counts nothing. The op has no tree, so
        // it emits the step once the draws end (issue #3009).
        let mut opaque = RevCounters::default();
        let counters = rev.is_on().then_some(&mut opaque);
        let sampled = sample_task(self.ctx, id.kind(), sample, &task, true, counters).await;
        if rev.is_on() {
            add_counters(&mut state.reversibility, &opaque);
            metrics::emit(self.ctx, rev.mode, &opaque);
        }
        let report = match sampled {
            Ok(report) => report,
            Err(SampleFailure::Refused(crate::sampling::Refusal::Mandate { mandate }))
                if peer.is_some() =>
            {
                return (state, Err(mandate));
            }
            Err(failure) => {
                fail(&mut state, &failure.text());
                return (state, Ok(None));
            }
        };
        state.tokens_used = state
            .tokens_used
            .saturating_add(u64::from(report.usage.total()));
        state.flow_labels.extend(report.flow_labels.iter().cloned());
        // A mesh budget that refused a draw parks the agent, as it does for
        // a segment. The latest period end wins.
        let parked = report
            .draws
            .iter()
            .filter_map(|draw| draw.parked_until_ms)
            .max();
        if let Some(until_ms) = parked {
            state.status = AgentStatus::Parked { until_ms };
        }
        let Some(selected) = report.selected else {
            if parked.is_some() && report.usage.total() == 0 {
                // No draw spent a token, so the op can wait for the next
                // period. The caller holds a message from a person.
                state.last_stop = Some(AgentStop::BudgetExceeded);
                return (state, Ok(Some((AgentStop::BudgetExceeded, String::new()))));
            }
            let reason = format!(
                "no_accepted_draw: no draw of the strategy passed the scorer; the run stopped with {}",
                report.stopped.code()
            );
            fail(&mut state, &reason);
            return (state, Ok(None));
        };
        let run_id = format!("{}:s{}", state.incarnation, state.segments);
        state.segments = state.segments.saturating_add(1);
        let messages = crate::types::without_system(&selected.messages);
        let messages = crate::context_reset::without_restored(messages);
        state.transcript = trim_window(messages, profile.window);
        self.publish_selected(&mut state, stream, &task, &run_id, &selected);
        let (stop, answer) = (selected.stop, selected.text);
        state.last_stop = Some(stop);
        state.last_answer = Some(answer.clone());
        if task.deliver {
            let sent = Sent {
                source: mode.source(),
                run_id: &run_id,
                stop,
                answer: &answer,
            };
            self.deliver(&mut state, &task, sent).await;
        }
        if task.memory_writable() {
            self.keep_episode(&mut state, &run_id, stop, &answer).await;
        }
        (state, Ok(Some((stop, answer))))
    }

    /// Publish the selected answer of a strategy op on the durable stream
    /// of the agent, when the op streams. The draws stream nothing, so a
    /// reader sees only the answer that the run selected.
    fn publish_selected(
        &self,
        state: &mut AgentState,
        stream: bool,
        task: &AgentTask,
        run_id: &str,
        selected: &crate::types::AgentReport,
    ) {
        let Some(record) = selected_turn(stream, task, run_id, selected) else {
            return;
        };
        if let Err(err) = self.ctx.publish_durable_progress(record) {
            fail(state, &format!("{err}"));
        }
    }

    async fn deliver(&self, state: &mut AgentState, task: &AgentTask, sent: Sent<'_>) {
        let Some(text) = report_text(sent.source, sent.stop, sent.answer) else {
            return;
        };
        let report = Report {
            source: sent.source,
            run_id: RunId::new(sent.run_id),
            segment: 0,
            session_id: task.session_id.clone(),
            text,
            stop: sent.stop,
        };
        if let Err(err) = deliver(self.ctx, report).await {
            fail(state, &err);
        }
    }
}

/// What a peer message changes in its segment.
#[derive(Debug, Clone, Copy)]
struct PeerSegment<'a> {
    /// The member under the narrowed mandate.
    member: &'a Member,
    /// The workflow ids that wait on the message.
    waiting: &'a [String],
    /// Whether the op asks the model of the profile. A cascade asks only
    /// the models of its tiers.
    own_model: bool,
}

/// The parts of one report.
#[derive(Debug, Clone, Copy)]
struct Sent<'a> {
    source: ReportSource,
    run_id: &'a str,
    stop: AgentStop,
    answer: &'a str,
}

/// Give the task of a strategy op what each draw reads. That is the
/// mandate of a peer message, the transcript and the progress notes. It is
/// also the labels and the state memory.
fn draw_op_task(
    task: &mut AgentTask,
    state: &AgentState,
    profile: &AgentProfile,
    peer: Option<&PeerSegment<'_>>,
    access: Option<SnapshotAccess>,
) {
    if let Some(peer) = peer {
        let mandate = peer.member.mandate();
        task.mandate = Some(mandate.clone());
        task.read_only |= mandate.read_only;
        task.waiting = peer.waiting.to_vec();
    }
    // A draw saves no progress notes. Its notes would not reach the state,
    // so the next op would restore stale ones.
    task.context_reset = None;
    // A draw streams nothing, because the run may not select its answer.
    // The op publishes the selected answer itself.
    task.stream = false;
    task.history.clone_from(&state.transcript);
    task.flow_labels = state
        .flow_labels
        .iter()
        .chain(profile.mandate.iter().flat_map(|m| &m.flow_labels))
        .cloned()
        .collect();
    // A draw reads the notes of the agent, as a segment does. The kept
    // transcript drops the restored pair, and the state keeps its notes.
    if let Some(notes) = &state.notes {
        task.history
            .extend(crate::context_reset::restored(&notes.text));
        task.flow_labels.extend(notes.labels.iter().cloned());
    }
    if task.memory_in_state && !state.memory.is_empty() {
        // A draw reads the state memory but cannot edit it.
        let snapshot = render_state_memory(&state.memory, access);
        task.system = Some(match task.system.take() {
            Some(system) => format!("{system}\n\n{snapshot}"),
            None => snapshot,
        });
        task.flow_labels
            .extend(crate::memory::snapshot_labels(&state.memory));
    }
}

/// The snapshot access of a state-memory segment that has the `memory`
/// tool when `writable` is true.
///
/// The workflow renders this snapshot, so a replay rebuilds the prompt. A
/// history from before the patch gate rendered the legacy edit head, and
/// `None` keeps that head. The gate is asked at each render, so a writable
/// segment keeps the old wording too.
fn memory_access(ctx: &WorkflowContext, writable: bool) -> Option<SnapshotAccess> {
    if !ctx.patched(READ_ONLY_SNAPSHOT_PATCH) {
        None
    } else if writable {
        Some(SnapshotAccess::Edit)
    } else {
        Some(SnapshotAccess::Read)
    }
}

/// Render the state memory under `access`. `None` renders the legacy head.
fn render_state_memory(
    blocks: &[crate::memory::MemoryBlock],
    access: Option<SnapshotAccess>,
) -> String {
    access.map_or_else(
        || crate::memory::render_legacy_snapshot(blocks),
        |access| crate::memory::render_snapshot(blocks, access),
    )
}

/// The durable record of the selected answer of a strategy op, or `None`
/// when the op does not stream or the answer is empty.
fn selected_turn(
    stream: bool,
    task: &AgentTask,
    run_id: &str,
    selected: &crate::types::AgentReport,
) -> Option<crate::live::TurnText> {
    if !stream || selected.text.is_empty() {
        return None;
    }
    Some(crate::live::TurnText {
        kind: "turn".to_owned(),
        run_id: run_id.to_owned(),
        step: selected.steps_used,
        agent: task
            .mandate
            .as_ref()
            .map(|mandate| mandate.holder().to_owned()),
        text: selected.text.clone(),
    })
}

/// The run tree of one segment of the agent `id`. It holds the labels of
/// the agent, its rounds, its outbound peer numbers and the mode that the
/// op read.
///
/// `op` is who started the op, and the mode that the op read. A message,
/// a peer message and a tick each open a fresh unit. A follow-up continues
/// the unit of its seed and opens none (issue #3004).
fn segment_tree(
    state: &mut AgentState,
    id: &AgentId,
    profile: &AgentProfile,
    run_id: String,
    waiting: Vec<String>,
    op: (Mode<'_>, RevRun),
) -> Tree {
    // Each op counts from zero, and `fold_segment` adds its total.
    let (source, mode) = op;
    let mut rev = RevCounters::default();
    let unit = match source {
        Mode::Followup(seed) => UnitState::resume(mode, seed.as_ref()),
        Mode::Attended(_) | Mode::Heartbeat(_) | Mode::Peer => UnitState::first(mode, &mut rev),
    };
    Tree {
        root: run_id,
        rounds: state.rounds,
        delegations: 0,
        exercised: state
            .flow_labels
            .iter()
            .chain(profile.mandate.iter().flat_map(|m| &m.flow_labels))
            .cloned()
            .collect(),
        released: Released::new(),
        records: Vec::new(),
        outbox: Outbox {
            // A new life counts from 1 again, so the id holds it.
            from: format!("{id}@{}", state.incarnation),
            self_id: id.as_str().to_owned(),
            waiting,
            sent: std::mem::take(&mut state.outbound_seq),
            mesh: profile.mesh.clone(),
        },
        mode,
        rev,
        unit,
        // The demotions and the cumulative count cross ops and
        // continue-as-new (issue #3005). An op that is `Off` reads neither.
        demoted: if mode.is_on() {
            state.demoted.clone()
        } else {
            BTreeMap::new()
        },
        violations: if mode.is_on() { state.violations } else { 0 },
        // The pending entries cross ops, control ops and continue-as-new
        // (issue #3025). Only an op under `Enforce` that passed the phase
        // 2 patch reads them. Any other op starts empty and records
        // nothing new.
        unresolved: if crate::workflow::reconciles(mode) {
            state.unresolved.clone()
        } else {
            crate::reversibility::Unresolveds::new()
        },
        // The shadow pending set never persists, so each op starts it
        // empty (issue #3028).
        shadow_pending: crate::reversibility::Unresolveds::new(),
        // An undo of a workspace token that an earlier `retain` ended gets
        // `Expired` (issue #3043). An op that is `Off` reads no undo.
        registry: crate::reversibility::registry::Registry::with_expired(
            state.expired_undos.iter().cloned(),
        ),
        accepted: None,
    }
}

/// Keep what a segment did in the state, whether it failed or not.
///
/// A failed op keeps what its tools and turns did to the labels, the tokens
/// and the memory. Only the transcript stays as it was.
///
/// Returns the seed of the unit of the op, which a booking writes (issue
/// #3004). An op that is `Off` gives no seed.
fn fold_segment(state: &mut AgentState, progress: &mut Progress, tree: Tree) -> Option<UnitSeed> {
    let seed = tree.mode.is_on().then(|| tree.unit.seed());
    // The counters of the op cross ops and continue-as-new (issue #2998).
    if let Some(total) = progress.rev_total(&tree) {
        add_counters(&mut state.reversibility, &total);
    }
    // So do the demotions and the cumulative count (issue #3005). An op
    // only adds to them, so an op that is `Off` keeps them as they were.
    if tree.mode.is_on() {
        state.demoted = tree.demoted;
        state.violations = tree.violations;
    }
    // The pending entries go back only from an op that read them (issue
    // #3025). Any other op keeps them as they were, so a later op under
    // `Enforce` still gates.
    if crate::workflow::reconciles(tree.mode) {
        state.unresolved = tree.unresolved;
    }
    state.steer = progress.steer.take().unwrap_or_default();
    state.sent = progress.sent.take();
    // A memory edit is part of the op, so it commits with the snapshot.
    if let Some(memory) = progress.memory.take() {
        state.memory = memory;
    }
    // The snapshot commits the state that the harness holds, so the window
    // of each open held undo ends with the op (issue #3044).
    expire_undos(&mut state.expired_undos, tree.registry.open_held_names());
    if let Some(until_ms) = progress.parked_until.take() {
        state.status = AgentStatus::Parked { until_ms };
    }
    // A tool call that a failed op ran still changed the workspace.
    if let Some(mount) = progress.workspace.take() {
        if mount.head != state.workspace {
            state.workspace_labels.clone_from(&tree.exercised);
            // The op runs its `retain` now, which ends the window of each
            // open workspace token (issue #3043).
            expire_undos(
                &mut state.expired_undos,
                tree.registry.open_workspace_names(),
            );
        }
        state.workspace = mount.head;
    }
    state.rounds = tree.rounds;
    state.outbound_seq = tree.outbox.sent;
    state.flow_labels = tree.exercised;
    state.tokens_used = state
        .tokens_used
        .saturating_add(u64::from(progress.usage.total()));
    seed
}

/// Add the undo names `names` of expired workspace tokens to `expired`
/// (issue #3043), and those of expired held undos (issue #3044). A full
/// list drops its oldest name, so the list stays within
/// [`MAX_EXPIRED_UNDOS`].
///
/// [`MAX_EXPIRED_UNDOS`]: crate::reversibility::registry::MAX_EXPIRED_UNDOS
fn expire_undos(expired: &mut VecDeque<String>, names: Vec<String>) {
    use crate::reversibility::registry::MAX_EXPIRED_UNDOS;
    for name in names {
        if expired.len() >= MAX_EXPIRED_UNDOS {
            expired.pop_front();
        }
        expired.push_back(name);
    }
}

/// Keep the transcript and the notes of a segment of `task` that ended.
///
/// The transcript drops the system prompt and is cut to `window`. The state
/// keeps the notes, so the transcript holds no copy of them (issue #2453).
/// The notes last past the op, as a memory note does. So only a segment
/// that may write memory keeps them. A silent tick or a failed op keeps no
/// transcript, so it changes no notes either.
fn keep_segment(task: &AgentTask, state: &mut AgentState, progress: &mut Progress, window: u32) {
    let messages = crate::types::without_system(&progress.messages);
    state.transcript = trim_window(crate::context_reset::without_restored(messages), window);
    if progress.reset.restore && task.memory_writable() {
        state.notes = progress.reset.notes.take();
    }
}

/// Give a segment of `task` the notes of the agent (issue #2453). The
/// segment reads them, so it takes their labels.
///
/// A segment that may not write memory keeps no notes. A reset would drop
/// the history of the agent and keep no summary of it. So such a segment
/// gets no reset and no `save_progress` tool. It still reads the notes.
fn open_notes(task: &mut AgentTask, state: &AgentState, progress: &mut Progress, tree: &mut Tree) {
    if task.context_reset.is_none() {
        return;
    }
    if !task.memory_writable() {
        task.context_reset = None;
    }
    if let Some(notes) = &state.notes {
        tree.exercised.extend(notes.labels.iter().cloned());
    }
    progress.reset.notes.clone_from(&state.notes);
    progress.reset.restore = true;
}

/// Put the state memory of the agent into the system prompt of a segment.
///
/// The prompt is fixed for the segment, so a provider prompt cache keeps
/// it. The run reads every entry, so it takes their labels. The labels of
/// the agent hold them already, because only a run of the agent writes its
/// memory. The extend keeps the rule when a later control resets the labels.
fn open_memory(
    state: &mut AgentState,
    task: &mut AgentTask,
    tree: &mut Tree,
    access: Option<SnapshotAccess>,
) -> Vec<crate::memory::MemoryBlock> {
    if state.memory.is_empty() {
        state.memory = crate::memory::MemoryBlock::defaults();
    }
    let snapshot = render_state_memory(&state.memory, access);
    task.system = Some(match task.system.take() {
        Some(system) => format!("{system}\n\n{snapshot}"),
        None => snapshot,
    });
    tree.exercised
        .extend(crate::memory::snapshot_labels(&state.memory));
    state.memory.clone()
}

/// Whether a mesh budget refused the first turn of a segment (issue
/// #2272). The refusal parks the agent, and no tool round ran since
/// `rounds`. A segment runs only while the agent is open, so a park after
/// it comes from that segment.
const fn refused_untouched(state: &AgentState, rounds: u32) -> bool {
    matches!(state.status, AgentStatus::Parked { .. }) && state.rounds == rounds
}

/// Hold `op` first in line, within the bound of the inbox.
fn hold_first(state: &mut AgentState, op: AgentOp) {
    let before = state.held.len();
    hold(state, op);
    // A full queue refuses the op, and the order stays as it was.
    if state.held.len() > before
        && let Some(last) = state.held.pop_back()
    {
        state.held.push_front(last);
    }
}

/// Put a work op at the end of the held queue.
///
/// The queue has a bound. An op past it fails, and the error names it, so
/// no op leaves without a trace. The refused op comes back, so the caller
/// can answer a peer that waits on it.
fn hold(state: &mut AgentState, op: AgentOp) -> Option<AgentOp> {
    if state.held.len() < MAX_HELD_OPS {
        state.held.push_back(op);
        return None;
    }
    let id = match &op {
        AgentOp::UserMessage(message) => message.message_id.clone(),
        AgentOp::PeerMessage(envelope) => Some(format!("{}:{}", envelope.from, envelope.seq)),
        _ => None,
    };
    fail(
        state,
        &format!(
            "the held queue is full ({MAX_HELD_OPS} ops); the op {} was refused",
            id.as_deref().unwrap_or("without an id")
        ),
    );
    Some(op)
}

/// The error of a child pass that did not write all its facts, or `None`.
fn pass_problem(report: &ConsolidationReport) -> Option<String> {
    use crate::consolidate::ConsolidationStop;
    match report.stop {
        ConsolidationStop::Completed if report.facts_refused == 0 => None,
        ConsolidationStop::NothingToDo => None,
        ConsolidationStop::Completed => Some(format!(
            "the consolidation pass refused {} facts: {}",
            report.facts_refused,
            report.refusals.first().map_or("", String::as_str)
        )),
        stop => Some(format!("the consolidation pass ended as {stop:?}")),
    }
}

/// Apply each operator clear of a demotion that waits (issue #2996).
///
/// An op whose mode is not `Off` calls it before it builds its tree, so
/// the gate of the op sees the cleared map. Each clear clears one exact
/// entry with a matching count, and counts in `demotions_cleared`.
///
/// A clear that clears nothing keeps the map and sets `last_error`, so
/// `describe` shows it. It counts no failed op, because the op still runs.
/// A peer reply reports an error only when `failures` grows, so the sender
/// of a completed op reads no clear refusal.
fn apply_clears(state: &mut AgentState, opened: &mut RevCounters) {
    for payload in std::mem::take(&mut state.pending_clears) {
        match apply_clear_payload(&mut state.demoted, payload) {
            Ok(()) => {
                opened.demotions_cleared = opened.demotions_cleared.saturating_add(1);
            }
            Err(refused) => state.last_error = Some(cut(&format!("{refused}"), MAX_ERROR_BYTES)),
        }
    }
}

/// Add `add` to the cumulative counters of an agent, which start at zero.
///
/// The counters live in a `Box`. A `Box` deref in this body would be a raw
/// pointer that `harvest-verify` cannot read, so the `AsMut` call of std
/// reaches the counters instead.
fn add_counters(counters: &mut Option<Box<RevCounters>>, add: &RevCounters) {
    AsMut::<RevCounters>::as_mut(counters.get_or_insert_default()).merge(add);
}

/// Count a failed op and keep its error.
fn fail(state: &mut AgentState, error: &str) {
    state.failures = state.failures.saturating_add(1);
    state.last_error = Some(cut(error, MAX_ERROR_BYTES));
}

/// Cut `text` to at most `max` bytes, on a `char` boundary.
pub(crate) fn cut(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

/// Keep at most `window` messages of `messages`.
///
/// The cut lands on a user message, so a tool call never loses its result.
/// When the last user message starts more than `window` messages from the
/// end, the transcript keeps the whole last exchange.
fn trim_window(messages: Vec<ChatMessage>, window: u32) -> Vec<ChatMessage> {
    let window = usize::try_from(window).unwrap_or(usize::MAX);
    if messages.len() <= window {
        return messages;
    }
    if window == 0 {
        return Vec::new();
    }
    let earliest = messages.len() - window;
    let starts = |message: &ChatMessage| message.role == ChatRole::User;
    let cut = messages
        .iter()
        .enumerate()
        .skip(earliest)
        .find(|(_, message)| starts(message))
        .or_else(|| messages.iter().enumerate().rev().find(|(_, m)| starts(m)))
        .map_or(0, |(at, _)| at);
    messages.into_iter().skip(cut).collect()
}

/// The run read of one kind, as an activity: the bare profile, and
/// whether an overlay store is installed. See [`ProfileRead`].
///
/// # Errors
///
/// Returns an error only when no harness is installed.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_profile(
    ctx: &ActivityContext,
    kind: String,
) -> Result<Option<ProfileRead>, String> {
    Ok(harness(ctx)?.profile_read(&kind))
}

/// The op read of one kind, as an activity (issue #2372): the run profile
/// with the active overlay applied, and its version. See
/// [`AgentHarness::overlaid_profile`](crate::AgentHarness::overlaid_profile).
///
/// # Errors
///
/// Returns a non-retryable error that names the version when the overlay
/// does not apply. Returns a retryable error when the store fails.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_profile_overlay(
    ctx: &ActivityContext,
    request: OverlayRead,
) -> Result<ProfileRead, String> {
    harness(ctx)?.overlaid_profile(&request).await
}

/// Clear one memory scope, as an activity.
///
/// # Errors
///
/// Returns an error when no store is installed or the store cannot clear.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_memory_reset(ctx: &ActivityContext, scope: MemoryScope) -> Result<(), String> {
    harness(ctx)?.memory_reset(scope).await
}

/// Count the entries of one memory scope, as an activity.
///
/// # Errors
///
/// Returns an error when no store is installed or the store fails.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_memory_count(ctx: &ActivityContext, scope: MemoryScope) -> Result<u64, String> {
    harness(ctx)?.memory_count(scope).await
}

/// Count the transcript windows of one session, as an activity. Returns
/// `None` when the store cannot count.
///
/// # Errors
///
/// Returns an error when the store fails.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_transcript_count(
    ctx: &ActivityContext,
    session: SessionId,
) -> Result<Option<u64>, String> {
    harness(ctx)?.transcript_count(session).await
}

/// Delete the transcript windows of one session and count them, as an
/// activity. Returns `None` when the store cannot erase by session.
///
/// # Errors
///
/// Returns an error when the store fails.
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_transcript_erase(
    ctx: &ActivityContext,
    session: SessionId,
) -> Result<Option<u64>, String> {
    harness(ctx)?.transcript_erase(session).await
}

/// Delete the snapshots of the scope of `mount` that are older than its
/// head, as an activity (issue #2274). Returns the number deleted.
///
/// # Errors
///
/// Returns an error when no store is installed or the store fails.
#[activity(
    start_to_close = "5m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_workspace_retain(
    ctx: &ActivityContext,
    mount: WorkspaceMount,
) -> Result<u64, String> {
    harness(ctx)?.workspace_retain(mount).await
}

/// The highest generation of a workspace key in `scope`, as an activity
/// (issue #2274). A new life of an agent starts above it. It only reads.
///
/// # Errors
///
/// Returns an error when the store fails.
#[activity(
    start_to_close = "5m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_workspace_floor(ctx: &ActivityContext, scope: String) -> Result<u64, String> {
    harness(ctx)?.workspace_floor(&scope).await
}

/// Delete every workspace snapshot of the scope of `mount` below its
/// generation, as an activity (issue #2274). Returns the number deleted.
/// With no store installed it deletes nothing.
///
/// # Errors
///
/// Returns an error when the store fails.
#[activity(
    start_to_close = "5m",
    retry = RetryPolicy::exponential(3, Duration::from_secs(1))
)]
pub async fn agent_workspace_reset(
    ctx: &ActivityContext,
    mount: WorkspaceMount,
) -> Result<u64, String> {
    harness(ctx)?.workspace_reset(mount).await
}

/// The signal name of an agent op.
#[must_use]
pub const fn op_signal() -> &'static str {
    ENTITY_OP_SIGNAL
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::message::ContentPart;

    #[test]
    fn a_workspace_generation_grows_and_follows_the_clock() {
        assert_eq!(next_generation(0, 1_000), 1_000);
        assert_eq!(next_generation(1_000, 1_000), 1_001, "one clock grows");
        assert_eq!(next_generation(5_000, 1_000), 5_001, "a clock behind");
        assert_eq!(next_generation(7, -1), 8, "a time before 1970");
        assert_eq!(next_generation(u64::MAX, 0), u64::MAX);
    }

    #[test]
    fn a_wake_exists_where_chrono_gave_one() {
        assert_eq!(
            wake_time(1_700_000_000_123),
            Some(Timestamp::constant(1_700_000_000, 123_000_000))
        );
        assert_eq!(wake_time(CHRONO_MAX_MS), Some(Timestamp::MAX));
        assert_eq!(wake_time(CHRONO_MIN_MS), Some(Timestamp::MIN));
        assert_eq!(wake_time(CHRONO_MAX_MS + 1), None);
        assert_eq!(wake_time(CHRONO_MIN_MS - 1), None);
        assert_eq!(wake_time(i64::MAX), None);
    }

    /// Issue #2998. `AgentState.reversibility` holds the counters of the
    /// current life. Each op that is not `Off` adds its total, a failed op
    /// included, and continue-as-new carries the sum. An `Off` op adds
    /// nothing and keeps `None`. Each op opens its own unit (issue #3002).
    #[test]
    fn the_state_counters_cross_ops_and_continue_as_new() {
        use crate::reversibility::RevCounters;
        let shadow = RevRun {
            mode: RevMode::Shadow,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        let id = AgentId::new("support", "acct-1").unwrap();
        let profile = AgentProfile::new("support");
        let op = |state: &mut AgentState, mode: RevRun, units: u64, delegated: u64| {
            let op = (Mode::Attended(None), mode);
            let mut tree = segment_tree(state, &id, &profile, "r".into(), Vec::new(), op);
            let own_unit = RevCounters {
                units: u64::from(mode.is_on()),
                ..RevCounters::default()
            };
            assert_eq!(tree.rev, own_unit, "each op counts only its own unit");
            tree.rev.units = units;
            let mut progress = Progress::new("r".into(), Vec::new());
            progress.merge_rev(Some(&RevCounters {
                units: delegated,
                ..RevCounters::default()
            }));
            fold_segment(state, &mut progress, tree);
        };
        let counted = |units: u64| {
            Some(Box::new(RevCounters {
                units,
                ..RevCounters::default()
            }))
        };

        let mut state = AgentState::default();
        op(&mut state, RevRun::OFF, 0, 0);
        assert_eq!(state.reversibility, None);

        op(&mut state, shadow, 1, 2);
        assert_eq!(state.reversibility, counted(3));
        op(&mut state, shadow, 4, 0);
        assert_eq!(state.reversibility, counted(7));
        // An `Off` op keeps the counts of the earlier ops.
        op(&mut state, RevRun::OFF, 0, 0);
        assert_eq!(state.reversibility, counted(7));

        // Continue-as-new carries the state as its input.
        let wire = serde_json::to_value(&state).unwrap();
        assert_eq!(wire["reversibility"], serde_json::json!({"units": 7}));
        let mut carried: AgentState = serde_json::from_value(wire).unwrap();
        assert_eq!(carried.reversibility, counted(7));
        op(&mut carried, shadow, 1, 0);
        assert_eq!(carried.reversibility, counted(8));

        // An op that is not `Off` and counts nothing still sets the field.
        let mut fresh = AgentState::default();
        op(&mut fresh, shadow, 0, 0);
        assert_eq!(fresh.reversibility, Some(Box::default()));
    }

    /// Issue #3004. A follow-up op continues the unit of its seed and
    /// counts no unit. A missing seed starts `Committed`. Each other op
    /// opens a fresh unit. An op that is `Off` reads no seed.
    #[test]
    fn a_followup_op_continues_the_unit_of_its_seed() {
        use crate::reversibility::{Phase, SeedPhase};
        let shadow = RevRun {
            mode: RevMode::Shadow,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        let id = AgentId::new("support", "acct-1").unwrap();
        let profile = AgentProfile::new("support");
        let beat = AgentHeartbeat::every(std::time::Duration::from_secs(60));
        let tree = |mode: Mode<'_>, run: RevRun| {
            let mut state = AgentState::default();
            segment_tree(
                &mut state,
                &id,
                &profile,
                "r".into(),
                Vec::new(),
                (mode, run),
            )
        };
        let seed = UnitSeed {
            seq: 4,
            phase: SeedPhase::Committed,
        };
        let continued = tree(Mode::Followup(Some(seed)), shadow);
        assert_eq!(
            (continued.unit.seq, continued.unit.phase),
            (4, Phase::Committed)
        );
        assert_eq!(continued.rev.units, 0, "a follow-up opens no unit");
        let dropped = tree(Mode::Followup(None), shadow);
        assert_eq!(
            (dropped.unit.seq, dropped.unit.phase),
            (1, Phase::Committed)
        );
        let off = tree(Mode::Followup(Some(seed)), RevRun::OFF);
        assert_eq!((off.unit.seq, off.unit.phase), (1, Phase::Open));
        for fresh in [Mode::Attended(None), Mode::Heartbeat(&beat), Mode::Peer] {
            let opened = tree(fresh, shadow);
            assert_eq!((opened.unit.seq, opened.unit.phase), (1, Phase::Open));
            assert_eq!(opened.rev.units, 1, "{fresh:?}");
        }
    }

    /// Issue #3005. An op that is not `Off` starts its tree from the
    /// demotions and the cumulative count of the state, and writes them
    /// back. An `Off` op reads neither and keeps both. Continue-as-new
    /// carries them as its input.
    #[test]
    fn the_demotions_cross_ops_and_continue_as_new() {
        use crate::reversibility::demote;
        let shadow = RevRun {
            mode: RevMode::Shadow,
            vocab: 1,
            unknown_outcome: false,
            compensation: false,
        };
        let id = AgentId::new("support", "acct-1").unwrap();
        let profile = AgentProfile::new("support");
        let op = |state: &mut AgentState, mode: RevRun, violate: bool| {
            let op = (Mode::Attended(None), mode);
            let mut tree = segment_tree(state, &id, &profile, "r".into(), Vec::new(), op);
            if mode.is_on() {
                assert_eq!(tree.demoted, state.demoted, "the op reads the state");
                assert_eq!(tree.violations, state.violations);
            } else {
                assert!(tree.demoted.is_empty(), "an Off op reads nothing");
                assert_eq!(tree.violations, 0);
            }
            if violate {
                demote(&mut tree.demoted, native_key_of("send"));
                tree.violations = tree.violations.saturating_add(1);
            }
            let mut progress = Progress::new("r".into(), Vec::new());
            fold_segment(state, &mut progress, tree);
        };
        let mut state = AgentState::default();
        op(&mut state, shadow, true);
        op(&mut state, shadow, true);
        let expected = serde_json::json!({"native:send": {"violations": 2}});
        assert_eq!(serde_json::to_value(&state.demoted).unwrap(), expected);
        assert_eq!(state.violations, 2);
        op(&mut state, RevRun::OFF, true);
        assert_eq!(serde_json::to_value(&state.demoted).unwrap(), expected);
        assert_eq!(state.violations, 2, "an Off op keeps the count");

        let wire = serde_json::to_value(&state).unwrap();
        assert_eq!(wire["demoted"], expected);
        assert_eq!(wire["violations"], serde_json::json!(2));
        let next: AgentState = serde_json::from_value(wire).unwrap();
        assert_eq!(next.demoted, state.demoted);
        assert_eq!(next.violations, 2);
    }

    /// Issue #3025. Only an op under `Enforce` that passed the phase 2
    /// patch reads the pending entries of the state and writes them back.
    /// Any other op starts with none and keeps the state as it was.
    #[test]
    fn only_a_patched_enforce_op_reads_and_writes_the_pending_entries() {
        let id = AgentId::new("support", "acct-1").unwrap();
        let profile = AgentProfile::new("support");
        let run = |mode: RevMode, unknown_outcome: bool| RevRun {
            mode,
            vocab: 1,
            unknown_outcome,
            compensation: false,
        };
        let entry: crate::reversibility::Unresolved = serde_json::from_value(serde_json::json!({
            "signal": "tool_reconcile:0:0:c1",
            "step": 0,
            "call_id": "c1",
            "cause": "tool_error",
        }))
        .unwrap();
        let mut pending = crate::reversibility::Pending::default();
        pending.entries.push(entry);
        let mut state = AgentState::default();
        state.unresolved.insert("send_x".to_owned(), pending);
        let held = state.unresolved.clone();
        let op = |state: &mut AgentState, mode: RevRun, clear: bool| {
            let op = (Mode::Attended(None), mode);
            let mut tree = segment_tree(state, &id, &profile, "r".into(), Vec::new(), op);
            let read = tree.unresolved.clone();
            if clear {
                tree.unresolved.clear();
            }
            let mut progress = Progress::new("r".into(), Vec::new());
            fold_segment(state, &mut progress, tree);
            read
        };
        for other in [
            RevRun::OFF,
            run(RevMode::Shadow, false),
            run(RevMode::Shadow, true),
            run(RevMode::Enforce, false),
        ] {
            assert!(op(&mut state, other, true).is_empty(), "{other:?}");
            assert_eq!(state.unresolved, held, "{other:?} keeps the state");
        }
        let enforce = run(RevMode::Enforce, true);
        assert_eq!(op(&mut state, enforce, false), held);
        assert_eq!(state.unresolved, held);
        assert_eq!(op(&mut state, enforce, true), held);
        assert!(state.unresolved.is_empty(), "the op writes its map back");
    }

    /// The tool key of a native tool.
    fn native_key_of(tool: &str) -> String {
        crate::reversibility::native_key(tool)
    }

    /// Issue #3005. The integration test `no_control_op_changes_the_demotions`
    /// sends each `Control` variant to a running agent and checks that the
    /// demotions stay. `no_control_op_clears_a_pending_entry` does the same
    /// for the pending entries (issue #3025). This test names each variant once in an exhaustive
    /// match. So a new variant fails to compile here, and its author adds it
    /// to the list of that test too.
    #[test]
    fn every_control_variant_is_named_once() {
        fn name(control: &Control) -> &'static str {
            match control {
                Control::Pause { .. } => "pause",
                Control::Resume => "resume",
                Control::ResetMemory => "reset_memory",
                Control::ClearTranscript => "clear_transcript",
                Control::ResetWorkspace => "reset_workspace",
                Control::SetHeartbeat { .. } => "set_heartbeat",
                Control::ReloadProfile => "reload_profile",
            }
        }
        let every = [
            Control::Pause { reason: None },
            Control::Resume,
            Control::ResetMemory,
            Control::ClearTranscript,
            Control::ResetWorkspace,
            Control::SetHeartbeat {
                setting: HeartbeatSetting::Off,
            },
            Control::ReloadProfile,
        ];
        let names: BTreeSet<&str> = every.iter().map(name).collect();
        assert_eq!(names.len(), every.len(), "each variant is named once");
    }

    #[test]
    fn an_id_is_a_kind_and_a_name() {
        let id = AgentId::new("support", "acct-42").unwrap();
        assert_eq!(id.as_str(), "support/acct-42");
        assert_eq!(id.kind(), "support");
        assert_eq!(id.name(), "acct-42");
        // The name may hold a slash.
        let nested = AgentId::parse("support/eu/acct-42").unwrap();
        assert_eq!(nested.kind(), "support");
        assert_eq!(nested.name(), "eu/acct-42");
    }

    #[test]
    fn a_bad_id_is_refused() {
        assert!(matches!(
            AgentId::parse("support"),
            Err(AgentIdError::Shape(_))
        ));
        assert!(matches!(
            AgentId::parse("Support/a"),
            Err(AgentIdError::Kind(_))
        ));
        assert!(matches!(AgentId::parse("/a"), Err(AgentIdError::Kind(_))));
        assert!(matches!(AgentId::parse("s/"), Err(AgentIdError::Name(_))));
        assert!(matches!(
            AgentId::parse("s/a b"),
            Err(AgentIdError::Name(_))
        ));
        let long = format!("s/{}", "a".repeat(MAX_AGENT_NAME_BYTES + 1));
        assert!(matches!(AgentId::parse(&long), Err(AgentIdError::Name(_))));
    }

    #[test]
    fn an_id_decodes_only_when_valid() {
        let id: AgentId = serde_json::from_value(serde_json::json!("a/b")).unwrap();
        assert_eq!(id.as_str(), "a/b");
        assert!(serde_json::from_value::<AgentId>(serde_json::json!("nope")).is_err());
    }

    fn best_of(n: u32) -> crate::sampling::OpSample {
        crate::sampling::OpSample::new(
            crate::sampling::SampleStrategy::best_of_n(n),
            crate::sampling::ScorerRef::deterministic("exact_match").unwrap(),
        )
    }

    #[test]
    fn a_message_carries_a_sample_on_the_wire() {
        let op = AgentOp::message("hi").with_sample(best_of(3));
        let value = serde_json::to_value(&op).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "type": "user_message",
                "text": "hi",
                "sample": {"strategy": {"best_of_n": {"n": 3}}, "scorer": {"id": "exact_match"}},
            })
        );
        assert_eq!(serde_json::from_value::<AgentOp>(value).unwrap(), op);
        let plain = serde_json::to_value(AgentOp::message("hi")).unwrap();
        assert!(plain.get("sample").is_none(), "no sample sends no key");
        let resume = AgentOp::Control(Control::Resume);
        assert_eq!(resume.clone().with_sample(best_of(2)), resume);
        let old: AgentOp =
            serde_json::from_value(serde_json::json!({"type": "user_message", "text": "hi"}))
                .unwrap();
        assert_eq!(old, AgentOp::message("hi"), "an op with no sample decodes");
    }

    #[test]
    fn a_sample_with_an_unknown_key_does_not_decode() {
        let value = serde_json::json!({
            "type": "user_message",
            "text": "hi",
            "sample": {"strategy": {"best_of_n": {"n": 3}}, "scorer": {"id": "x"}, "max_drawz": 9},
        });
        assert!(serde_json::from_value::<AgentOp>(value).is_err());
    }

    fn envelope_value() -> serde_json::Value {
        serde_json::json!({
            "type": "peer_message",
            "from": "triage/t1@life",
            "sender": "triage",
            "seq": 1,
            "text": "hi",
            "mandate": {"chain": ["triage"], "max_depth": 3, "max_delegations": 4, "max_draws": 2},
        })
    }

    #[test]
    fn a_peer_envelope_with_an_unknown_mandate_key_fails_to_decode() {
        let op: AgentOp = serde_json::from_value(envelope_value()).unwrap();
        let AgentOp::PeerMessage(envelope) = op else {
            panic!("a peer message decodes as one");
        };
        assert_eq!(envelope.mandate.max_draws, Some(2));
        let mut value = envelope_value();
        value["mandate"]["max_fan"] = serde_json::json!(1);
        let err = serde_json::from_value::<AgentOp>(value).unwrap_err();
        assert!(err.to_string().contains("max_fan"), "{err}");
        // The strict read covers the envelope only. A typed mandate still
        // drops an unknown key, so a stored task or profile reads.
        let typed: Mandate = serde_json::from_value(serde_json::json!({
            "chain": ["triage"], "max_depth": 3, "max_delegations": 4, "max_fan": 1,
        }))
        .unwrap();
        assert_eq!(typed.chain, ["triage"]);
    }

    #[test]
    fn a_streaming_op_publishes_only_the_selected_answer() {
        let selected: crate::types::AgentReport = serde_json::from_value(serde_json::json!({
            "stop": "completed",
            "text": "b",
            "steps_used": 2,
            "tool_calls": 0,
            "usage": {"input_tokens": 1, "output_tokens": 1},
            "messages": [],
        }))
        .unwrap();
        let task = AgentTask::new("x").mandate(Mandate::new("desk"));
        let record = selected_turn(true, &task, "life:s4", &selected).unwrap();
        assert_eq!(record.kind, "turn");
        assert_eq!(record.run_id, "life:s4");
        assert_eq!(record.step, 2);
        assert_eq!(record.agent.as_deref(), Some("desk"));
        assert_eq!(record.text, "b");
        assert!(selected_turn(false, &task, "life:s4", &selected).is_none());
        let empty = crate::types::AgentReport {
            text: String::new(),
            ..selected
        };
        assert!(selected_turn(true, &task, "life:s4", &empty).is_none());
    }

    #[test]
    fn a_steer_message_with_a_sample_sends_no_steer_signal() {
        let op = AgentOp::urgent("hi", "m-1", Urgency::Steer).with_sample(best_of(2));
        assert!(
            Agent::urgency_signal(&op).is_none(),
            "it runs as its own op"
        );
        let interrupt = AgentOp::urgent("hi", "m-2", Urgency::Interrupt).with_sample(best_of(2));
        assert!(Agent::urgency_signal(&interrupt).is_some());
    }

    #[test]
    fn the_op_wire_form_is_tagged() {
        let op = AgentOp::message_with_id("hi", "m-1");
        assert_eq!(
            serde_json::to_value(&op).unwrap(),
            serde_json::json!({"type": "user_message", "text": "hi", "message_id": "m-1"})
        );
        let pause = AgentOp::Control(Control::Pause { reason: None });
        assert_eq!(
            serde_json::to_value(&pause).unwrap(),
            serde_json::json!({"type": "control", "action": "pause"})
        );
        assert_eq!(
            Agent::payload(&pause),
            serde_json::json!({"kind": "op", "op": {"type": "control", "action": "pause"}})
        );
        // `harvest agents reload` sends this form.
        let reload = AgentOp::Control(Control::ReloadProfile);
        assert_eq!(
            Agent::payload(&reload),
            serde_json::json!({"kind": "op", "op": {"type": "control", "action": "reload_profile"}})
        );
    }

    /// Issue #3025. A state with no pending entry writes no
    /// `unresolved` key, so a run with no opt-in records the same bytes.
    /// A pending entry crosses a checkpoint.
    #[test]
    fn an_empty_pending_map_writes_no_key() {
        let wire = serde_json::to_value(AgentState::default()).unwrap();
        assert!(wire.get("unresolved").is_none(), "{wire}");

        let mut state = AgentState::default();
        let entry: crate::reversibility::Unresolved = serde_json::from_value(serde_json::json!({
            "signal": "tool_reconcile:0:0:c1",
            "step": 0,
            "call_id": "c1",
            "cause": "timeout",
        }))
        .unwrap();
        let mut pending = crate::reversibility::Pending::default();
        pending.entries.push(entry);
        state.unresolved.insert("send_x".to_owned(), pending);
        let wire = serde_json::to_value(&state).unwrap();
        assert_eq!(wire["unresolved"]["send_x"]["entries"][0]["call_id"], "c1");
        let back: AgentState = serde_json::from_value(wire).unwrap();
        assert_eq!(back, state);
    }

    #[test]
    fn an_old_state_decodes_with_defaults() {
        let state: AgentState = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(state, AgentState::default());
        assert_eq!(state.status, AgentStatus::Open);
    }

    #[test]
    fn a_profile_decodes_from_its_kind_alone() {
        let profile: AgentProfile =
            serde_json::from_value(serde_json::json!({"kind": "support"})).unwrap();
        assert_eq!(profile, AgentProfile::new("support"));
    }

    fn text(role: ChatRole, text: &str) -> ChatMessage {
        ChatMessage::text(role, text)
    }

    fn tool_result() -> ChatMessage {
        ChatMessage {
            role: ChatRole::Tool,
            content: vec![ContentPart::ToolResult {
                tool_call_id: "c".into(),
                content: "ok".into(),
            }],
        }
    }

    #[test]
    fn the_window_cuts_on_a_user_message() {
        let messages = vec![
            text(ChatRole::User, "u1"),
            text(ChatRole::Assistant, "a1"),
            text(ChatRole::User, "u2"),
            text(ChatRole::Assistant, "call"),
            tool_result(),
            text(ChatRole::Assistant, "a2"),
        ];
        // Five messages would start on the reply a1. The cut moves on to u2.
        let kept = trim_window(messages.clone(), 5);
        assert_eq!(kept, messages[2..].to_vec());
        assert_eq!(trim_window(messages.clone(), 6), messages);
        assert_eq!(trim_window(messages, 0), Vec::new());
    }

    #[test]
    fn the_window_keeps_the_last_exchange_whole() {
        let messages = vec![
            text(ChatRole::User, "u1"),
            text(ChatRole::Assistant, "call"),
            tool_result(),
            text(ChatRole::Assistant, "call"),
            tool_result(),
        ];
        // No user message starts in the last two. The whole exchange stays.
        assert_eq!(trim_window(messages.clone(), 2), messages);
    }

    #[test]
    fn a_long_error_is_cut_on_a_char_boundary() {
        let error = "é".repeat(MAX_ERROR_BYTES);
        let kept = cut(&error, MAX_ERROR_BYTES);
        assert!(kept.len() <= MAX_ERROR_BYTES);
        assert!(error.starts_with(&kept));
    }

    #[test]
    fn a_full_held_queue_refuses_and_names_the_op() {
        let mut state = AgentState::default();
        for n in 0..MAX_HELD_OPS {
            hold(&mut state, AgentOp::message(format!("m{n}")));
        }
        hold(&mut state, AgentOp::message_with_id("late", "m-late"));
        assert_eq!(state.held.len(), MAX_HELD_OPS);
        assert_eq!(state.failures, 1);
        assert!(state.last_error.unwrap().contains("m-late"));
    }

    #[test]
    fn the_segment_task_follows_the_profile() {
        let id = AgentId::new("support", "a").unwrap();
        let profile = AgentProfile::new("support")
            .system("Be brief.")
            .memory(AgentMemory::Store)
            .deliver();
        let task = profile.segment_task(&id, "hi", Mode::Attended(None));
        assert_eq!(task.input, "hi");
        assert_eq!(task.system.as_deref(), Some("Be brief."));
        assert_eq!(task.session_id, Some(SessionId::new("support/a")));
        assert_eq!(task.memory_scope, Some(MemoryScope::new("agent:support/a")));
        assert!(task.deliver);
        assert!(!task.read_only);
        let beat = AgentHeartbeat::every(Duration::from_secs(60));
        let unattended = profile.segment_task(&id, "tick", Mode::Heartbeat(&beat));
        assert!(unattended.read_only && unattended.unattended);
    }

    /// A heartbeat that asks for every flag.
    fn wide_heartbeat(every_secs: u64) -> AgentHeartbeat {
        let mut beat = AgentHeartbeat::every(Duration::from_secs(every_secs)).allow_actions();
        beat.allow_memory_writes = true;
        beat
    }

    #[test]
    fn a_custom_heartbeat_keeps_a_flag_only_when_the_profile_heartbeat_sets_it() {
        let wide = wide_heartbeat(600);
        // With no profile heartbeat, no flag holds.
        for profile in [None, Some(&AgentProfile::new("watch"))] {
            let narrowed = wide.clone().narrowed(profile);
            assert!(!narrowed.allow_actions && !narrowed.allow_memory_writes);
        }
        let read_only =
            AgentProfile::new("watch").heartbeat(AgentHeartbeat::every(Duration::from_secs(600)));
        let narrowed = wide.clone().narrowed(Some(&read_only));
        assert!(!narrowed.allow_actions && !narrowed.allow_memory_writes);
        // The profile heartbeat sets both flags, so both hold.
        let open = AgentProfile::new("watch").heartbeat(wide_heartbeat(600));
        let narrowed = wide.narrowed(Some(&open));
        assert!(narrowed.allow_actions && narrowed.allow_memory_writes);
        // A flag that the custom heartbeat does not ask for stays off.
        let quiet = AgentHeartbeat::every(Duration::from_secs(600)).narrowed(Some(&open));
        assert!(!quiet.allow_actions && !quiet.allow_memory_writes);
    }

    #[test]
    fn a_custom_heartbeat_takes_the_smaller_bounds() {
        let profile = AgentProfile::new("watch")
            .max_steps(8)
            .max_total_tokens(1_000);
        let mut beat = AgentHeartbeat::every(Duration::from_secs(600));
        // A heartbeat with no bounds of its own takes the profile bounds.
        let narrowed = beat.clone().narrowed(Some(&profile));
        assert_eq!(narrowed.max_steps, Some(8));
        assert_eq!(narrowed.max_total_tokens, Some(1_000));
        // A wider bound shrinks to the profile bound. A smaller bound stays.
        beat.max_steps = Some(50);
        beat.max_total_tokens = Some(100);
        let narrowed = beat.clone().narrowed(Some(&profile));
        assert_eq!(narrowed.max_steps, Some(8));
        assert_eq!(narrowed.max_total_tokens, Some(100));
        // The bounds of the profile heartbeat apply before the profile bounds.
        let mut base = AgentHeartbeat::every(Duration::from_secs(600));
        base.max_steps = Some(2);
        base.max_total_tokens = Some(50);
        let narrowed = beat.narrowed(Some(&profile.heartbeat(base)));
        assert_eq!(narrowed.max_steps, Some(2));
        assert_eq!(narrowed.max_total_tokens, Some(50));
        // With no token bound anywhere, the heartbeat keeps its own.
        let mut free = AgentHeartbeat::every(Duration::from_secs(600));
        free.max_total_tokens = Some(70);
        let narrowed = free.narrowed(Some(&AgentProfile::new("watch")));
        assert_eq!(narrowed.max_total_tokens, Some(70));
    }

    #[test]
    fn a_custom_heartbeat_ticks_no_faster_than_the_floor() {
        let fast = AgentHeartbeat::every(Duration::from_secs(1));
        let floor = |profile: Option<&AgentProfile>| fast.clone().narrowed(profile).every_secs;
        // With no profile heartbeat, the floor is the minimum.
        assert_eq!(floor(None), MIN_CUSTOM_HEARTBEAT_SECS);
        assert_eq!(
            floor(Some(&AgentProfile::new("watch"))),
            MIN_CUSTOM_HEARTBEAT_SECS
        );
        // A faster profile heartbeat lowers the floor to its own interval.
        let quick =
            AgentProfile::new("watch").heartbeat(AgentHeartbeat::every(Duration::from_secs(10)));
        assert_eq!(floor(Some(&quick)), 10);
        // A slower profile heartbeat does not raise the floor.
        let slow =
            AgentProfile::new("watch").heartbeat(AgentHeartbeat::every(Duration::from_secs(3_600)));
        assert_eq!(floor(Some(&slow)), MIN_CUSTOM_HEARTBEAT_SECS);
        // An interval above the floor stays.
        let lazy = AgentHeartbeat::every(Duration::from_mins(15));
        assert_eq!(lazy.narrowed(Some(&quick)).every_secs, 900);
    }

    #[test]
    fn a_custom_heartbeat_model_needs_the_profile_mandate() {
        let profile = AgentProfile::new("watch").mandate(Mandate::new("watch").models(["cheap"]));
        let every = Duration::from_secs(600);
        let strong = AgentHeartbeat::every(every).model("strong");
        assert_eq!(strong.narrowed(Some(&profile)).model, None);
        let cheap = AgentHeartbeat::every(every).model("cheap");
        assert_eq!(
            cheap.narrowed(Some(&profile)).model.as_deref(),
            Some("cheap")
        );
    }
}
