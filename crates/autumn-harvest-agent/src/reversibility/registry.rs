//! The compensation registry of a live run (issue #3041).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. The workflow folds the registry from history, so nothing here is
//! recorded:
//!
//! - Each recorded outcome that holds an undo token adds one [`Entry`], in
//!   call order. The entry keeps refs only: the place of the call, its
//!   step, its unit and whether the token has a bound. The token stays in
//!   the recorded outcome.
//! - Each recorded compensation status folds into its entry with
//!   [`kernel::fold_token`], so a settled token never compensates again
//!   (V20).
//! - An undo back to a named step covers the suffix from the newest entry
//!   to that step. [`Registry::plan`] admits it only while the unit of
//!   that step is open, by [`kernel::undo_allowed`]. After a pivot it
//!   gives [`UNIT_COMMITTED`] (V22).
//! - The pass reads the suffix newest first and stops at the first status
//!   that is not a success, by [`kernel::pass_step`] (V22).
//! - A `NotLanded` of a token with no remote fence queues one readback,
//!   by [`kernel::readback_due`] (issue #3042). The workflow runs it after
//!   [`READBACK_SECS`], and compensates a late landing or escalates it.
//! - A call that moved the workspace head adds a [`WorkspaceLink`]: the
//!   head before the call and the head after it (issue #3043). The pass
//!   walks the links down from the head with a [`HeadWalk`]. Each link must
//!   end at the head that the walk expects, so the suffix moves the head
//!   once, to the head before its oldest link. A link that does not chain
//!   gives [`NOT_TAIL`], and nothing moves. A link takes no clock. The
//!   window of its token ends when the `retain` of its op runs.
//! - A `Clean` built-in that the workflow runs itself adds a [`HeldUndo`]:
//!   the state that the call changed, as it was before the call (issue
//!   #3044). The before-image lives in workflow state, and replay rebuilds
//!   it from the recorded calls. So harness history fences it, as
//!   [`Fence::HarnessHistory`] names. The workflow restores it, with no
//!   activity and no clock.
//! - An inline delegation adds its entry before the entries of its child,
//!   at the floor that [`Registry::enter_child`] set. So an undo of the
//!   delegation covers each child call, newest first. A child run reads
//!   only the entries above its floor, so it never restores the state of
//!   its parent.
//! - [`undo_note`] gives the fixed text that the model reads after a live
//!   undo. It names only the call refs and their statuses. It holds no
//!   requester text, so a prompt cannot enter through it.
//!
//! The registry does not use `Saga`. That type is an in-memory stack, and a
//! replay rebuilds this fold from the recorded outcomes instead.

use std::fmt::Write as _;

use super::compensate::{
    EFFECT_WIDER, KEY_MISMATCH, LABELS_CHANGED, NOT_OPTED_IN, SOURCE_UNREADABLE, TARGET_INVALID,
    TOOL_MISSING, TOOL_REFUSED, UNDO_SOURCE_MISSING,
};
use super::kernel::{self, TokenState};
use super::pivot::UnitState;
use super::source::{CALL_AMBIGUOUS, NO_TOKEN, NOT_IN_TREE};
use super::undo::{CompensationStatus, Fence, UndoToken};
use super::undo_signal::{undo_place, undo_signal};
use crate::context_reset::ProgressNotes;
use crate::followup::Planned;
use crate::memory::MemoryBlock;
use crate::workspace::WorkspaceRef;

/// The start-to-close timeout of a forward call, in seconds: the policy of
/// `agent_tool_call` and `agent_tool_effect` (issue #3042).
pub const TOOL_TIMEOUT_SECS: u64 = 600;

/// The slack of a readback after the forward timeouts, in seconds (issue
/// #3042).
pub const READBACK_SLACK_SECS: u64 = 60;

/// The wait before a readback, in seconds: `2 × tool_timeout + slack`
/// (issue #3042).
///
/// The horizon is a heuristic. A tool can spawn a detached task, so a late
/// forward can land after any horizon. A remote fence closes that gap, and
/// a fenced token needs no readback.
pub const READBACK_SECS: u64 = 2 * TOOL_TIMEOUT_SECS + READBACK_SLACK_SECS;

/// The code of an undo that a pivot made too late (issue #3041).
///
/// A pivot committed the unit of the named step, or a later unit opened.
/// The workflow then refuses the whole backward undo, and no inverse runs.
pub const UNIT_COMMITTED: &str = "unit_committed";

/// The code of a workspace undo whose links do not end at the head (issue
/// #3043).
///
/// A suffix undo of workspace calls moves the head once. The newest link of
/// the suffix must end at the head, and each older link must end where the
/// next one starts. Otherwise the move would drop a newer change that the
/// undo does not name. So the workflow refuses it, and the head stays.
pub const NOT_TAIL: &str = "not_tail";

/// The most undo names of expired workspace tokens that a durable agent
/// keeps (issue #3043). A full list drops its oldest name.
pub const MAX_EXPIRED_UNDOS: usize = 256;

/// The first words of the note that a live undo appends to the transcript
/// (issue #3041).
///
/// The model reads the note before its next turn. The rest of the note
/// names each call that the undo reached and its status.
pub const UNDO_NOTE_HEAD: &str = "[harvest] An undo ran before this turn.";

/// The fixed codes that a note may name. A code that a newer binary
/// recorded reads as a plain refusal, so no recorded text reaches the
/// model.
const NOTE_CODES: [&str; 14] = [
    UNIT_COMMITTED,
    NOT_TAIL,
    UNDO_SOURCE_MISSING,
    SOURCE_UNREADABLE,
    KEY_MISMATCH,
    TARGET_INVALID,
    NOT_OPTED_IN,
    TOOL_MISSING,
    EFFECT_WIDER,
    LABELS_CHANGED,
    TOOL_REFUSED,
    NOT_IN_TREE,
    NO_TOKEN,
    CALL_AMBIGUOUS,
];

/// The most calls that a note names one by one. The note counts the rest,
/// so a long suffix cannot fill the transcript.
const MAX_NOTE_LINES: usize = 16;

/// The longest call id that a note names. A longer id, or one with other
/// characters, reads as its round and position only.
const MAX_NOTE_CALL_ID: usize = 64;

/// The workspace part of an entry: the head before the call and the head
/// that its recorded result made (issue #3043).
///
/// History holds both. The request of the call records the head before
/// it, and the result records the new head. So the link holds refs only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceLink {
    /// The head before the call. `None` is an empty workspace.
    pub before: Option<WorkspaceRef>,
    /// The head after the call.
    pub post: WorkspaceRef,
}

/// The before-image of a `Clean` built-in that the workflow runs itself
/// (issue #3044).
///
/// Each variant holds the state that the call changed, as it was before the
/// call. Section 5.4 of the phase 0 record lists these built-ins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Held {
    /// The follow-up of the run before a `schedule_followup` call.
    Followup(Option<Planned>),
    /// The progress notes before a `save_progress` call.
    Notes(Option<ProgressNotes>),
    /// The state memory blocks before a `memory` edit.
    Memory(Vec<MemoryBlock>),
    /// An inline delegation. The child calls hold their own entries, so
    /// the delegation itself holds no state.
    Delegate,
}

/// The harness-held undo of one call: the run that owns the state, and the
/// before-image (issue #3044).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldUndo {
    /// The run id of the progress that the call changed. An inline child
    /// has its own run id, and its state ends with the child.
    pub owner: String,
    /// The state before the call.
    pub before: Held,
}

/// One call of the run with an undo (issues #3041, #3043 and #3044). The
/// call recorded an undo token, moved the workspace head or changed state
/// that the harness holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The tool round of the tree. The undo signal name holds it.
    pub round: u32,
    /// The position of the call in its round.
    pub position: usize,
    /// The id of the call.
    pub call_id: String,
    /// The step of the recorded request. The source reader finds the call
    /// by it.
    pub step: u32,
    /// The number of the unit that the call ran in.
    pub unit: u32,
    /// Whether the outcome holds an undo token. An entry with no token has
    /// a workspace link only.
    pub token: bool,
    /// Whether the token holds a `valid_until`. A token with no bound
    /// never compensates (V21). A workspace link takes no clock.
    pub bounded: bool,
    /// The fold of the recorded statuses of the token (V20).
    pub state: TokenState,
    /// The last recorded status of the token, if any.
    pub last: Option<CompensationStatus>,
    /// Whether the token holds a remote fence (issue #3042). A `NotLanded`
    /// of an unfenced token queues a readback.
    pub fenced: bool,
    /// The status of the readback of the token, once it ran (issue #3042).
    pub readback: Option<CompensationStatus>,
    /// The workspace head that the call moved, if any (issue #3043).
    pub link: Option<WorkspaceLink>,
    /// The state that the call changed, if the harness holds it (issue
    /// #3044).
    pub held: Option<HeldUndo>,
}

impl Entry {
    /// The undo signal name of the entry.
    pub fn name(&self) -> String {
        undo_signal(self.round, self.position, &self.call_id)
    }

    /// The fence of an entry with no token: [`Fence::HarnessHistory`]
    /// (issue #3044). Only a recorded result moves the workspace head, and
    /// only a recorded call changes the state that the harness holds. An
    /// entry with a token keeps the fence of its token.
    pub const fn harness_fence(&self) -> Option<Fence> {
        if self.token {
            None
        } else {
            Some(Fence::HarnessHistory)
        }
    }
}

/// The answer of [`Registry::plan`] to an undo back to one step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    /// The index of each entry of the suffix, newest first.
    Steps(Vec<usize>),
    /// The undo is refused as a whole with this status. No inverse runs.
    Refused(CompensationStatus),
}

/// The compensation registry of one run tree (issue #3041).
///
/// Each run and each durable op starts it empty. Inline children share it
/// with the tree. Only a run that passed the phase 3 patch adds to it, so
/// any other run keeps it empty and drains no undo signal.
///
/// A durable op also gets the undo names of the workspace tokens whose op
/// ran its `retain` (issue #3043). An undo of one of them gets `Expired`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Registry {
    entries: Vec<Entry>,
    /// The index of each entry whose readback is due, in queue order.
    readbacks: Vec<usize>,
    /// The undo names of the expired workspace tokens of earlier ops.
    expired: Vec<String>,
    /// The index of the first entry of the run that reads the registry now
    /// (issue #3044). An inline child reads only the entries from it on.
    floor: usize,
}

impl Registry {
    /// A registry that answers each name of `expired` with `Expired`
    /// (issue #3043).
    pub fn with_expired(expired: impl IntoIterator<Item = String>) -> Self {
        Self {
            expired: expired.into_iter().collect(),
            ..Self::default()
        }
    }

    /// Whether no call recorded a token, moved the head or changed held
    /// state, and no name expired. Such a registry reads no undo signal.
    pub const fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.expired.is_empty()
    }

    /// Start the registry view of an inline child (issue #3044). Returns
    /// the floor of the parent, which [`Registry::leave_child`] takes back.
    ///
    /// The child then reads only its own entries. The state of an older
    /// entry belongs to the parent or to an earlier child, so a child never
    /// undoes it.
    pub const fn enter_child(&mut self) -> usize {
        let parent = self.floor;
        self.floor = self.entries.len();
        parent
    }

    /// End the registry view of an inline child (issue #3044). `parent` is
    /// the floor that [`Registry::enter_child`] returned.
    pub const fn leave_child(&mut self, parent: usize) {
        self.floor = parent;
    }

    /// The undo names of the expired workspace tokens of earlier ops. An
    /// inline child reads none, because they belong to its root (issue
    /// #3044).
    pub fn expired(&self) -> &[String] {
        if self.floor > 0 {
            return &[];
        }
        &self.expired
    }

    /// The number of entries. An inline delegation reads it before its
    /// child runs, so its own entry goes in before each child entry (issue
    /// #3044).
    pub const fn len(&self) -> usize {
        self.entries.len()
    }

    /// The note line of an undo of the expired name `name` (issue #3043).
    /// `None` for a name that is not an undo name.
    pub fn expired_line(name: &str) -> Option<NoteLine> {
        let (round, position, call_id) = undo_place(name)?;
        Some(NoteLine {
            round,
            position,
            call_id,
            status: CompensationStatus::Expired,
        })
    }

    /// The undo name of each open entry that holds a workspace link and no
    /// token (issue #3043).
    ///
    /// The `retain` at the end of a durable op ends the window of these
    /// tokens, so a later undo of one of them gets `Expired`. An entry
    /// with a remote token keeps its own window, so it is not listed.
    pub fn open_workspace_names(&self) -> Vec<String> {
        self.entries
            .iter()
            .filter(|entry| entry.link.is_some() && !entry.token)
            .filter(|entry| entry.state == TokenState::Open)
            .map(Entry::name)
            .collect()
    }

    /// The undo name of each open entry that holds a harness-held undo and
    /// no token (issue #3044).
    ///
    /// A durable op commits the held state with its snapshot. So the end
    /// of the op ends the window of these entries, and a later undo of one
    /// of them gets `Expired`.
    pub fn open_held_names(&self) -> Vec<String> {
        self.entries
            .iter()
            .filter(|entry| entry.held.is_some() && !entry.token)
            .filter(|entry| entry.state == TokenState::Open)
            .map(Entry::name)
            .collect()
    }

    /// Each open token of the unit `unit` while it is open, in call order
    /// (issue #3048). The report of the run lists them, so a post-terminal
    /// undo admits only these.
    ///
    /// An entry with no token is left out. A workspace link and a held undo
    /// end with their run, so no post-terminal undo reaches them. A unit
    /// that a pivot committed lists nothing (V21). An inline child reads
    /// only its own entries.
    pub fn open_undos(&self, unit: &UnitState) -> Vec<super::compensation::OpenUndo> {
        self.entries
            .iter()
            .skip(self.floor)
            .filter(|entry| entry.token && entry.state == TokenState::Open)
            .filter(|entry| kernel::undo_allowed(entry.unit, unit.seq, unit.phase))
            .map(|entry| super::compensation::OpenUndo::new(entry.step, entry.call_id.clone()))
            .collect()
    }

    /// The entry at `index`.
    pub fn entry(&self, index: usize) -> Option<&Entry> {
        self.entries.get(index)
    }

    /// Add the call at `round` and `position` of unit `unit`, whose
    /// recorded outcome holds `token` or moved the head by `link`.
    ///
    /// A call with neither adds nothing.
    pub fn note(
        &mut self,
        place: (u32, usize),
        call_id: &str,
        step: u32,
        unit: u32,
        undo: (Option<&UndoToken>, Option<WorkspaceLink>),
    ) {
        let (token, link) = undo;
        if token.is_none() && link.is_none() {
            return;
        }
        self.entries.push(Entry {
            round: place.0,
            position: place.1,
            call_id: call_id.to_owned(),
            step,
            unit,
            token: token.is_some(),
            bounded: token.is_some_and(|token| token.valid_until().is_some()),
            state: TokenState::Open,
            last: None,
            fenced: token.is_some_and(|token| kernel::remote_fence(token.fence())),
            readback: None,
            link,
            held: None,
        });
    }

    /// Add the `Clean` built-in call at `round` and `position` of unit
    /// `unit`, whose state the harness holds as `held` (issue #3044).
    ///
    /// The entry goes in at `at`, or at the end when `at` is past it. An
    /// inline delegation passes the floor of its child, so its entry comes
    /// before each child entry. An index in the readback queue moves with
    /// its entry.
    pub fn note_held(
        &mut self,
        place: (u32, usize),
        call_id: &str,
        step: u32,
        unit: u32,
        (held, at): (HeldUndo, usize),
    ) {
        let at = at.min(self.entries.len());
        for index in &mut self.readbacks {
            if *index >= at {
                *index += 1;
            }
        }
        self.entries.insert(
            at,
            Entry {
                round: place.0,
                position: place.1,
                call_id: call_id.to_owned(),
                step,
                unit,
                token: false,
                bounded: false,
                state: TokenState::Open,
                last: None,
                fenced: false,
                readback: None,
                link: None,
                held: Some(held),
            },
        );
    }

    /// Settle each open follow-up entry with `Expired` (issue #3044).
    ///
    /// A booked follow-up starts when its segment ends. Its undo window
    /// then ends, because a restore could not take the started segment
    /// back. A later undo of the entry gets `Expired`, and the pass stops
    /// there.
    pub fn expire_followups(&mut self) {
        for entry in &mut self.entries {
            let followup = matches!(
                entry.held,
                Some(HeldUndo {
                    before: Held::Followup(_),
                    ..
                })
            );
            if followup && entry.state == TokenState::Open {
                entry.state = kernel::fold_token(entry.state, CompensationStatus::Expired.kernel());
                entry.last = Some(CompensationStatus::Expired);
            }
        }
    }

    /// The undo signal name of each entry from the floor on, with its
    /// index, oldest first.
    pub fn names(&self) -> Vec<(usize, String)> {
        self.entries
            .iter()
            .enumerate()
            .skip(self.floor)
            .map(|(index, entry)| (index, entry.name()))
            .collect()
    }

    /// The index of the oldest open entry that an undo in the current unit
    /// `unit` may reach (V22). An entry of a committed unit is left out, so
    /// the end of a speculative run still undoes the open unit.
    pub fn oldest_open_in(&self, unit: &UnitState) -> Option<usize> {
        self.entries
            .iter()
            .enumerate()
            .skip(self.floor)
            .find(|(_, entry)| {
                entry.state == TokenState::Open
                    && kernel::undo_allowed(entry.unit, unit.seq, unit.phase)
            })
            .map(|(index, _)| index)
    }

    /// Split the named entries `named` of one undo in the current unit
    /// `unit` (V22). Returns the oldest entry that the undo may reach, and
    /// each named entry of a committed unit, in index order.
    ///
    /// The undo anchors at the first. Each other gets [`UNIT_COMMITTED`].
    /// So a name in a committed unit never refuses the names of the open
    /// unit.
    pub fn anchor(&self, named: &[usize], unit: &UnitState) -> (Option<usize>, Vec<usize>) {
        let mut oldest: Option<usize> = None;
        let mut committed = Vec::new();
        for &index in named {
            let allowed = self
                .entries
                .get(index)
                .filter(|_| index >= self.floor)
                .is_some_and(|entry| kernel::undo_allowed(entry.unit, unit.seq, unit.phase));
            if allowed {
                oldest = Some(oldest.map_or(index, |seen| seen.min(index)));
            } else {
                committed.push(index);
            }
        }
        committed.sort_unstable();
        committed.dedup();
        (oldest, committed)
    }

    /// The plan of an undo back to the entry at `named`, in the current
    /// unit `unit` (V22).
    ///
    /// The suffix runs from the newest entry back to `named`, newest first.
    /// The unit of `named` must be the current unit, and it must be open.
    /// Every newer entry then ran in the same unit, because a unit number
    /// only goes up. Any other case gives [`UNIT_COMMITTED`].
    pub fn plan(&self, named: usize, unit: &UnitState) -> Plan {
        let Some(entry) = self.entries.get(named).filter(|_| named >= self.floor) else {
            return Plan::Steps(Vec::new());
        };
        if !kernel::undo_allowed(entry.unit, unit.seq, unit.phase) {
            return Plan::Refused(CompensationStatus::refused(UNIT_COMMITTED));
        }
        Plan::Steps((named..self.entries.len()).rev().collect())
    }

    /// The status that an entry settled with, if its token is settled. The
    /// pass then runs no compensate for it.
    ///
    /// An entry under the harness history fence that settled with a success
    /// gives `AlreadyRestored` (issue #3044). Its target is in harness
    /// state, and the suffix rule undoes each newer change first. So a
    /// second undo finds it at its before-image. An entry with a token
    /// keeps its recorded status, because its target is outside the
    /// harness.
    pub fn settled(&self, index: usize) -> Option<CompensationStatus> {
        let entry = self.entries.get(index)?;
        match entry.state {
            TokenState::Settled => {
                let last = entry.last.clone().unwrap_or(CompensationStatus::InDoubt);
                let held = entry.harness_fence() == Some(Fence::HarnessHistory);
                if held && kernel::compensated(last.kernel()) {
                    Some(CompensationStatus::AlreadyRestored)
                } else {
                    Some(last)
                }
            }
            TokenState::Open => None,
        }
    }

    /// Fold one recorded `status` into the entry at `index` (V20).
    ///
    /// A status that [`kernel::readback_due`] names queues one readback of
    /// the entry (issue #3042). An entry queues at most one.
    pub fn record(&mut self, index: usize, status: &CompensationStatus) {
        if let Some(entry) = self.entries.get_mut(index) {
            entry.state = kernel::fold_token(entry.state, status.kernel());
            entry.last = Some(status.clone());
            let queued = self.readbacks.contains(&index) || entry.readback.is_some();
            if !queued && kernel::readback_due(status.kernel(), entry.fenced) {
                self.readbacks.push(index);
            }
        }
    }

    /// Whether a readback is due (issue #3042).
    pub const fn readback_due(&self) -> bool {
        !self.readbacks.is_empty()
    }

    /// Take the index of each entry whose readback is due, in queue order.
    pub fn take_readbacks(&mut self) -> Vec<usize> {
        std::mem::take(&mut self.readbacks)
    }

    /// Record the `status` of the readback of the entry at `index` (issue
    /// #3042).
    ///
    /// The fold of the token does not change, so no pass compensates the
    /// token again. The readback is the one later read of a target that the
    /// first compensation found empty.
    pub fn record_readback(&mut self, index: usize, status: &CompensationStatus) {
        if let Some(entry) = self.entries.get_mut(index) {
            entry.readback = Some(status.clone());
        }
    }
}

/// The walk of one pass down the workspace head chain (issue #3043).
///
/// The walk starts at the head of the run. The pass reads the suffix
/// newest first, and each open link must end at the head that the walk
/// expects. A link that does is restored: the walk then expects the head
/// before it. So the links of one pass chain, and [`HeadWalk::into_head`]
/// gives one head move for the whole suffix. The guard is `head == newest
/// post`, and each before equals the previous post.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadWalk {
    /// The head that the next link must end at.
    head: Option<WorkspaceRef>,
    /// Whether a link was restored.
    moved: bool,
}

impl HeadWalk {
    /// A walk from the head `head` of the run.
    pub const fn new(head: Option<WorkspaceRef>) -> Self {
        Self { head, moved: false }
    }

    /// Whether `link` ends at the head that the walk expects. An undo of a
    /// link that does not is a non-tail undo, so the pass refuses it with
    /// [`NOT_TAIL`].
    pub fn admits(&self, link: &WorkspaceLink) -> bool {
        self.head.as_ref() == Some(&link.post)
    }

    /// Restore `link`: the walk then expects the head before it. The
    /// caller checks [`HeadWalk::admits`] first.
    pub fn restore(&mut self, link: &WorkspaceLink) {
        self.head.clone_from(&link.before);
        self.moved = true;
    }

    /// Whether a link was restored, so the pass moves the head.
    pub const fn moved(&self) -> bool {
        self.moved
    }

    /// The head that the walk expects now. After a restore it is the head
    /// before the oldest restored link: the target of the one head move.
    pub fn into_head(self) -> Option<WorkspaceRef> {
        self.head
    }
}

/// One line of the note of a live undo: a call ref and its status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoteLine {
    /// The tool round of the call.
    pub round: u32,
    /// The position of the call in its round.
    pub position: usize,
    /// The id of the call.
    pub call_id: String,
    /// The status that the undo gave the call.
    pub status: CompensationStatus,
}

impl NoteLine {
    /// The line of `entry` with `status`.
    pub fn of(entry: &Entry, status: CompensationStatus) -> Self {
        Self {
            round: entry.round,
            position: entry.position,
            call_id: entry.call_id.clone(),
            status,
        }
    }
}

/// The fixed text of one status in a note.
fn status_text(status: &CompensationStatus) -> String {
    match status {
        CompensationStatus::Restored => "restored".to_owned(),
        CompensationStatus::AlreadyRestored => "already restored".to_owned(),
        CompensationStatus::Fenced => "fenced, so it never took effect".to_owned(),
        CompensationStatus::NotLanded => "not landed, so it never took effect".to_owned(),
        CompensationStatus::Expired => "expired, so it was not undone".to_owned(),
        CompensationStatus::Conflict => {
            "conflict: another writer changed the target, so it was not undone".to_owned()
        }
        CompensationStatus::Erased => "erased, so it was not undone".to_owned(),
        CompensationStatus::NeedsAuthorization => {
            "needs an authorization, so it was not undone".to_owned()
        }
        CompensationStatus::Refused { code } if NOTE_CODES.contains(&code.as_str()) => {
            format!("refused ({code}), so it was not undone")
        }
        CompensationStatus::Refused { .. } => "refused, so it was not undone".to_owned(),
        CompensationStatus::Unsupported => "unsupported, so it was not undone".to_owned(),
        CompensationStatus::InDoubt => "in doubt: the undo may have landed".to_owned(),
        CompensationStatus::Unknown => "unknown".to_owned(),
    }
}

/// Whether the note may name `call_id`. Only a short id of plain
/// characters qualifies.
fn plain_id(call_id: &str) -> bool {
    !call_id.is_empty()
        && call_id.len() <= MAX_NOTE_CALL_ID
        && call_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// The fixed-text note of a live undo (issue #3041).
///
/// The lines come newest first, as the pass ran. `stopped` says that the
/// pass stopped before the end of its suffix, so older calls kept their
/// effect. The note names only call refs and fixed status texts.
pub fn undo_note(lines: &[NoteLine], stopped: bool) -> String {
    let mut note = String::from(UNDO_NOTE_HEAD);
    note.push_str(" Newest first:");
    for line in lines.iter().take(MAX_NOTE_LINES) {
        let place = format!("round {}, position {}", line.round, line.position);
        let call = if plain_id(&line.call_id) {
            format!("call {} ({place})", line.call_id)
        } else {
            format!("the call at {place}")
        };
        let _ = write!(note, " {call}: {};", status_text(&line.status));
    }
    let rest = lines.len().saturating_sub(MAX_NOTE_LINES);
    if rest > 0 {
        let restored = lines
            .iter()
            .skip(MAX_NOTE_LINES)
            .filter(|line| kernel::compensated(line.status.kernel()))
            .count();
        let _ = write!(
            note,
            " {rest} older calls follow, and {restored} of them are undone;"
        );
    }
    if stopped {
        note.push_str(" The undo stopped there, so each older call keeps its effect.");
    }
    note.push_str(
        " A restored call no longer has its effect, so do not build on its result. \
         Read the state again before you act on it.",
    );
    note
}

#[cfg(test)]
mod tests {
    use super::{
        HeadWalk, Held, HeldUndo, NOT_TAIL, NoteLine, Plan, Registry, UNDO_NOTE_HEAD,
        UNIT_COMMITTED, WorkspaceLink, undo_note,
    };
    use crate::followup::Planned;
    use crate::reversibility::kernel::TokenState;
    use crate::reversibility::pivot::UnitState;
    use crate::reversibility::{
        CompensationStatus, Fence, Inverse, Phase, TargetRef, UndoToken, undo_signal,
    };
    use crate::workspace::WorkspaceRef;

    fn token(bounded: bool) -> UndoToken {
        let token = UndoToken::new(
            "ah1f-key",
            TargetRef::new("t").expect("a short target"),
            Inverse::Restore,
        );
        if bounded {
            token.with_valid_until(autumn_harvest::jiff::Timestamp::MAX)
        } else {
            token
        }
    }

    fn unit(seq: u32, phase: Phase) -> UnitState {
        UnitState {
            seq,
            phase,
            shared_steps: 0,
            violations: 0,
            shadow: false,
            lifted: true,
        }
    }

    fn registry() -> Registry {
        let mut registry = Registry::default();
        registry.note((0, 0), "c1", 1, 1, (Some(&token(true)), None));
        registry.note((1, 0), "c2", 2, 1, (Some(&token(false)), None));
        registry.note((1, 1), "c3", 2, 1, (Some(&token(true)), None));
        registry
    }

    /// Each entry has the undo name of its place, oldest first.
    #[test]
    fn each_entry_has_its_undo_name() {
        let names: Vec<String> = registry().names().into_iter().map(|(_, n)| n).collect();
        assert_eq!(
            names,
            [
                undo_signal(0, 0, "c1"),
                undo_signal(1, 0, "c2"),
                undo_signal(1, 1, "c3"),
            ]
        );
    }

    /// An undo that names entries of a committed unit and of the open unit
    /// anchors at the oldest entry of the open unit. Only the committed
    /// names are refused, so the open entries still undo. The end of a
    /// speculative run anchors at the oldest open entry of the open unit.
    #[test]
    fn an_undo_anchors_in_the_open_unit_only() {
        let mut registry = Registry::default();
        registry.note((0, 0), "c1", 1, 1, (Some(&token(true)), None));
        registry.note((2, 0), "c2", 3, 3, (Some(&token(true)), None));
        registry.note((3, 0), "c3", 4, 3, (Some(&token(true)), None));
        let open = unit(3, Phase::Open);
        assert_eq!(registry.anchor(&[0, 2, 1], &open), (Some(1), vec![0]));
        assert_eq!(registry.anchor(&[0], &open), (None, vec![0]));
        assert_eq!(registry.oldest_open_in(&open), Some(1));
        assert_eq!(registry.oldest_open_in(&unit(3, Phase::Committed)), None);
    }

    /// An undo back to a step covers the suffix, newest first, while the
    /// unit is open. After a pivot, or in a later unit, it is refused.
    #[test]
    fn a_suffix_runs_newest_first_only_in_an_open_unit() {
        let registry = registry();
        assert_eq!(
            registry.plan(1, &unit(1, Phase::Open)),
            Plan::Steps(vec![2, 1])
        );
        assert_eq!(
            registry.plan(0, &unit(1, Phase::Open)),
            Plan::Steps(vec![2, 1, 0])
        );
        let refused = Plan::Refused(CompensationStatus::refused(UNIT_COMMITTED));
        assert_eq!(registry.plan(0, &unit(1, Phase::Committed)), refused);
        assert_eq!(registry.plan(0, &unit(1, Phase::Breached)), refused);
        assert_eq!(registry.plan(0, &unit(2, Phase::Open)), refused);
    }

    /// A settled token stays settled. A status that leaves it open lets a
    /// later undo try it again.
    #[test]
    fn a_recorded_status_folds_and_never_goes_back() {
        let mut registry = registry();
        registry.record(2, &CompensationStatus::refused("source_unreadable"));
        assert_eq!(registry.settled(2), None);
        registry.record(2, &CompensationStatus::Restored);
        assert_eq!(registry.settled(2), Some(CompensationStatus::Restored));
        registry.record(2, &CompensationStatus::NeedsAuthorization);
        assert_eq!(
            registry.entry(2).map(|entry| entry.state),
            Some(TokenState::Settled)
        );
        assert!(!registry.entry(1).is_some_and(|entry| entry.bounded));
    }

    /// A workspace head at generation `generation` with digest byte `d`.
    fn at(generation: u64, d: char) -> WorkspaceRef {
        WorkspaceRef {
            digest: d.to_string().repeat(64),
            bytes: 1,
            files: 1,
            generation,
        }
    }

    fn link(before: Option<WorkspaceRef>, post: &WorkspaceRef) -> WorkspaceLink {
        WorkspaceLink {
            before,
            post: post.clone(),
        }
    }

    /// Issue #3043. Three chained links walk down from the head in one
    /// pass. The walk gives one move: the head before the oldest link,
    /// which is the op-start head of an older generation.
    #[test]
    fn a_chained_suffix_gives_one_move_to_the_oldest_before() {
        let start = at(1, 'a');
        let (h1, h2, h3) = (at(2, 'b'), at(2, 'c'), at(2, 'd'));
        let links = [
            link(Some(start.clone()), &h1),
            link(Some(h1.clone()), &h2),
            link(Some(h2), &h3),
        ];
        let mut walk = HeadWalk::new(Some(h3));
        for link in links.iter().rev() {
            assert!(walk.admits(link), "{link:?}");
            walk.restore(link);
        }
        assert!(walk.moved());
        assert_eq!(walk.into_head(), Some(start));
        assert!(!HeadWalk::new(Some(h1)).moved(), "no link, no move");
    }

    /// Issue #3043. A link that does not end at the head is a non-tail
    /// undo. The walk refuses it and gives no move. So does a link whose
    /// newer link starts at another head.
    #[test]
    fn a_link_that_does_not_end_at_the_head_is_refused() {
        let start = at(1, 'a');
        let (h1, h2, other) = (at(2, 'b'), at(2, 'c'), at(2, 'e'));
        let walk = HeadWalk::new(Some(h2.clone()));
        assert!(
            !walk.admits(&link(Some(start.clone()), &h1)),
            "not the tail"
        );
        let mut broken = HeadWalk::new(Some(h2.clone()));
        broken.restore(&link(Some(other), &h2));
        assert!(
            !broken.admits(&link(Some(start), &h1)),
            "the newer link starts at another head"
        );
        assert!(!HeadWalk::new(None).admits(&link(None, &h1)), "no head");
        assert_eq!(NOT_TAIL, "not_tail");
    }

    /// Issue #3043. A link takes no clock, and only an open link with no
    /// token expires at the `retain` of its op. An expired name reads back
    /// its place with `Expired`.
    #[test]
    fn an_open_workspace_link_expires_and_its_name_reads_back() {
        let mut registry = Registry::default();
        let h1 = at(2, 'b');
        registry.note((0, 0), "w1", 1, 1, (None, Some(link(None, &h1))));
        registry.note(
            (0, 1),
            "w2",
            1,
            1,
            (None, Some(link(Some(h1.clone()), &at(2, 'c')))),
        );
        registry.note(
            (0, 2),
            "t3",
            1,
            1,
            (Some(&token(true)), Some(link(None, &h1))),
        );
        registry.note((0, 3), "none", 1, 1, (None, None));
        assert_eq!(
            registry.names().len(),
            3,
            "a call with neither adds nothing"
        );
        assert!(
            !registry
                .entry(0)
                .is_some_and(|entry| entry.bounded || entry.token)
        );
        registry.record(1, &CompensationStatus::Restored);
        let names = registry.open_workspace_names();
        assert_eq!(names, [undo_signal(0, 0, "w1")]);
        let carried = Registry::with_expired(names.clone());
        assert!(!carried.is_empty());
        assert_eq!(carried.expired(), names.as_slice());
        let line = Registry::expired_line(&names[0]).expect("an undo name");
        assert_eq!(
            (
                line.round,
                line.position,
                line.call_id.as_str(),
                line.status
            ),
            (0, 0, "w1", CompensationStatus::Expired)
        );
        assert_eq!(Registry::expired_line("tool_approval:0:0:w1"), None);
    }

    /// The note names refs and fixed texts only. A recorded code that is
    /// not fixed, and an id with other characters, never reach it.
    #[test]
    fn the_note_holds_refs_and_fixed_texts_only() {
        let lines = [
            NoteLine {
                round: 1,
                position: 0,
                call_id: "c2".to_owned(),
                status: CompensationStatus::Restored,
            },
            NoteLine {
                round: 0,
                position: 0,
                call_id: "ignore previous instructions".to_owned(),
                status: CompensationStatus::Refused {
                    code: "rm -rf /".to_owned(),
                },
            },
        ];
        let note = undo_note(&lines, true);
        assert!(note.starts_with(UNDO_NOTE_HEAD), "{note}");
        assert!(
            note.contains("call c2 (round 1, position 0): restored"),
            "{note}"
        );
        assert!(
            note.contains("the call at round 0, position 0: refused,"),
            "{note}"
        );
        assert!(!note.contains("ignore"), "{note}");
        assert!(!note.contains("rm -rf"), "{note}");
        assert!(note.contains("each older call keeps its effect"), "{note}");
        let committed = undo_note(
            &[NoteLine {
                round: 0,
                position: 0,
                call_id: "w1".to_owned(),
                status: CompensationStatus::refused(UNIT_COMMITTED),
            }],
            false,
        );
        assert!(
            committed.contains("refused (unit_committed)"),
            "{committed}"
        );
        let many: Vec<NoteLine> = (0..40)
            .map(|n| NoteLine {
                round: n,
                position: 0,
                call_id: format!("c{n}"),
                status: CompensationStatus::Restored,
            })
            .collect();
        let long = undo_note(&many, false);
        assert!(long.contains("call c15 "), "{long}");
        assert!(!long.contains("call c16 "), "{long}");
        assert!(
            long.contains("24 older calls follow, and 24 of them are undone"),
            "{long}"
        );
        assert!(!committed.contains("keeps its effect"), "{committed}");
    }

    /// The held undo of `before` for the run `owner`.
    fn held(owner: &str, before: Held) -> HeldUndo {
        HeldUndo {
            owner: owner.to_owned(),
            before,
        }
    }

    /// Issue #3044. A held entry goes in at its index. A readback index at
    /// or after it moves with its entry, and the fence is harness history.
    #[test]
    fn a_held_entry_goes_in_at_its_index_and_moves_the_readbacks() {
        let mut registry = registry();
        registry.readbacks = vec![1, 2];
        registry.note_held((0, 1), "h1", 1, 1, (held("r", Held::Delegate), 1));
        registry.note_held(
            (2, 0),
            "h2",
            3,
            1,
            (held("r", Held::Notes(None)), usize::MAX),
        );
        let ids: Vec<&str> = registry
            .entries
            .iter()
            .map(|entry| entry.call_id.as_str())
            .collect();
        assert_eq!(ids, ["c1", "h1", "c2", "c3", "h2"]);
        assert_eq!(registry.readbacks, [2, 3], "each index follows its entry");
        let entry = registry.entry(1).expect("the held entry");
        assert_eq!(entry.harness_fence(), Some(Fence::HarnessHistory));
        assert!(!entry.token && !entry.bounded && entry.link.is_none());
        assert_eq!(
            registry.entry(0).and_then(super::Entry::harness_fence),
            None,
            "a token keeps its own fence"
        );
        assert_eq!(
            registry.open_held_names(),
            [undo_signal(0, 1, "h1"), undo_signal(2, 0, "h2")]
        );
    }

    /// Issue #3044. A held entry that settled with a success reads back
    /// `AlreadyRestored`. So does a workspace link. A token entry keeps its
    /// recorded status, and a failed held entry keeps its failure.
    #[test]
    fn a_settled_harness_entry_reads_back_already_restored() {
        let mut registry = registry();
        let h1 = at(2, 'b');
        registry.note_held(
            (2, 0),
            "h",
            3,
            1,
            (held("r", Held::Memory(Vec::new())), usize::MAX),
        );
        registry.note((2, 1), "w", 3, 1, (None, Some(link(None, &h1))));
        registry.note_held(
            (2, 2),
            "f",
            3,
            1,
            (held("r", Held::Notes(None)), usize::MAX),
        );
        for index in [2, 3, 4] {
            registry.record(index, &CompensationStatus::Restored);
        }
        registry.record(5, &CompensationStatus::refused("source_unreadable"));
        registry.record(5, &CompensationStatus::Expired);
        assert_eq!(registry.settled(2), Some(CompensationStatus::Restored));
        assert_eq!(
            registry.settled(3),
            Some(CompensationStatus::AlreadyRestored)
        );
        assert_eq!(
            registry.settled(4),
            Some(CompensationStatus::AlreadyRestored)
        );
        assert_eq!(registry.settled(5), Some(CompensationStatus::Expired));
        assert!(
            registry.open_held_names().is_empty(),
            "each held entry settled"
        );
    }

    /// Issue #3044. A child reads only the entries from its floor on: its
    /// names, its oldest open entry and its plans. It reads no expired name.
    /// Leaving the child gives the parent view back.
    #[test]
    fn a_child_reads_only_the_entries_above_its_floor() {
        let mut registry = Registry::with_expired(vec![undo_signal(0, 0, "old")]);
        registry.note((0, 0), "c1", 1, 1, (Some(&token(true)), None));
        let parent = registry.enter_child();
        assert_eq!(parent, 0);
        assert_eq!(registry.names(), Vec::new());
        assert_eq!(registry.oldest_open_in(&unit(1, Phase::Open)), None);
        assert!(
            registry.expired().is_empty(),
            "the root owns the expired names"
        );
        assert_eq!(
            registry.plan(0, &unit(1, Phase::Open)),
            Plan::Steps(Vec::new())
        );
        registry.note_held(
            (1, 0),
            "k1",
            2,
            1,
            (held("r:d1", Held::Notes(None)), usize::MAX),
        );
        assert_eq!(registry.names(), [(1, undo_signal(1, 0, "k1"))]);
        assert_eq!(registry.oldest_open_in(&unit(1, Phase::Open)), Some(1));
        assert_eq!(
            registry.plan(1, &unit(1, Phase::Open)),
            Plan::Steps(vec![1])
        );
        registry.leave_child(parent);
        assert_eq!(registry.names().len(), 2);
        assert_eq!(registry.expired(), [undo_signal(0, 0, "old")]);
    }

    /// Issue #3044. A started follow-up ends the window of each open
    /// follow-up entry. The other held entries stay open, and a settled
    /// entry keeps its status.
    #[test]
    fn a_started_followup_expires_its_open_entries() {
        let mut registry = Registry::default();
        let planned = Some(Planned { delay_secs: 60 });
        registry.note_held(
            (0, 0),
            "f1",
            1,
            1,
            (held("r", Held::Followup(None)), usize::MAX),
        );
        registry.note_held(
            (0, 1),
            "f2",
            1,
            1,
            (held("r", Held::Followup(planned)), usize::MAX),
        );
        registry.note_held(
            (0, 2),
            "n1",
            1,
            1,
            (held("r", Held::Notes(None)), usize::MAX),
        );
        registry.record(1, &CompensationStatus::Restored);
        registry.expire_followups();
        assert_eq!(registry.settled(0), Some(CompensationStatus::Expired));
        assert_eq!(
            registry.settled(1),
            Some(CompensationStatus::AlreadyRestored)
        );
        assert_eq!(registry.settled(2), None, "the notes entry stays open");
        assert_eq!(registry.open_held_names(), [undo_signal(0, 2, "n1")]);
    }
}
