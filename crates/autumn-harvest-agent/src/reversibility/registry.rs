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
use super::undo::{CompensationStatus, UndoToken};
use super::undo_signal::undo_signal;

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

/// The first words of the note that a live undo appends to the transcript
/// (issue #3041).
///
/// The model reads the note before its next turn. The rest of the note
/// names each call that the undo reached and its status.
pub const UNDO_NOTE_HEAD: &str = "[harvest] An undo ran before this turn.";

/// The fixed codes that a note may name. A code that a newer binary
/// recorded reads as a plain refusal, so no recorded text reaches the
/// model.
const NOTE_CODES: [&str; 10] = [
    UNIT_COMMITTED,
    UNDO_SOURCE_MISSING,
    SOURCE_UNREADABLE,
    KEY_MISMATCH,
    TARGET_INVALID,
    NOT_OPTED_IN,
    TOOL_MISSING,
    EFFECT_WIDER,
    LABELS_CHANGED,
    TOOL_REFUSED,
];

/// The most calls that a note names one by one. The note counts the rest,
/// so a long suffix cannot fill the transcript.
const MAX_NOTE_LINES: usize = 16;

/// The longest call id that a note names. A longer id, or one with other
/// characters, reads as its round and position only.
const MAX_NOTE_CALL_ID: usize = 64;

/// One call of the run that recorded an undo token (issue #3041).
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
    /// Whether the token holds a `valid_until`. A token with no bound
    /// never compensates (V21).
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
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Registry {
    entries: Vec<Entry>,
    /// The index of each entry whose readback is due, in queue order.
    readbacks: Vec<usize>,
}

impl Registry {
    /// Whether no call recorded a token.
    pub const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The entry at `index`.
    pub fn entry(&self, index: usize) -> Option<&Entry> {
        self.entries.get(index)
    }

    /// Add the call at `round` and `position` of unit `unit`, whose
    /// recorded outcome holds `token`.
    pub fn note(
        &mut self,
        place: (u32, usize),
        call_id: &str,
        step: u32,
        unit: u32,
        token: &UndoToken,
    ) {
        self.entries.push(Entry {
            round: place.0,
            position: place.1,
            call_id: call_id.to_owned(),
            step,
            unit,
            bounded: token.valid_until().is_some(),
            state: TokenState::Open,
            last: None,
            fenced: kernel::remote_fence(token.fence()),
            readback: None,
        });
    }

    /// The undo signal name of each entry, with its index, oldest first.
    pub fn names(&self) -> Vec<(usize, String)> {
        self.entries
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                (
                    index,
                    undo_signal(entry.round, entry.position, &entry.call_id),
                )
            })
            .collect()
    }

    /// The index of the oldest entry whose token is still open.
    pub fn oldest_open(&self) -> Option<usize> {
        self.entries
            .iter()
            .position(|entry| entry.state == TokenState::Open)
    }

    /// The plan of an undo back to the entry at `named`, in the current
    /// unit `unit` (V22).
    ///
    /// The suffix runs from the newest entry back to `named`, newest first.
    /// The unit of `named` must be the current unit, and it must be open.
    /// Every newer entry then ran in the same unit, because a unit number
    /// only goes up. Any other case gives [`UNIT_COMMITTED`].
    pub fn plan(&self, named: usize, unit: &UnitState) -> Plan {
        let Some(entry) = self.entries.get(named) else {
            return Plan::Steps(Vec::new());
        };
        if !kernel::undo_allowed(entry.unit, unit.seq, unit.phase) {
            return Plan::Refused(CompensationStatus::refused(UNIT_COMMITTED));
        }
        Plan::Steps((named..self.entries.len()).rev().collect())
    }

    /// The status that an entry settled with, if its token is settled. The
    /// pass then runs no compensate for it.
    pub fn settled(&self, index: usize) -> Option<CompensationStatus> {
        let entry = self.entries.get(index)?;
        match entry.state {
            TokenState::Settled => Some(entry.last.clone().unwrap_or(CompensationStatus::InDoubt)),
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
    use super::{NoteLine, Plan, Registry, UNDO_NOTE_HEAD, UNIT_COMMITTED, undo_note};
    use crate::reversibility::kernel::TokenState;
    use crate::reversibility::pivot::UnitState;
    use crate::reversibility::{
        CompensationStatus, Inverse, Phase, TargetRef, UndoToken, undo_signal,
    };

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
        }
    }

    fn registry() -> Registry {
        let mut registry = Registry::default();
        registry.note((0, 0), "c1", 1, 1, &token(true));
        registry.note((1, 0), "c2", 2, 1, &token(false));
        registry.note((1, 1), "c3", 2, 1, &token(true));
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
        assert_eq!(registry.oldest_open(), Some(0));
        registry.record(2, &CompensationStatus::Restored);
        assert_eq!(registry.settled(2), Some(CompensationStatus::Restored));
        registry.record(2, &CompensationStatus::NeedsAuthorization);
        assert_eq!(
            registry.entry(2).map(|entry| entry.state),
            Some(TokenState::Settled)
        );
        assert!(!registry.entry(1).is_some_and(|entry| entry.bounded));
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
}
