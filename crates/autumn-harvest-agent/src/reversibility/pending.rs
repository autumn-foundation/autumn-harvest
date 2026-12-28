//! The pending gate of a tool with an unresolved outcome (issue #3024).
//!
//! Section 5.5 of `docs/design/DESIGN-2972-2-unknown-outcome.md` holds the
//! rules, and R6 is the failure that the gate answers. A call whose outcome
//! stays `Unknown` under `Enforce` leaves an [`Unresolved`] entry for its
//! tool. The next call of that tool then asks a person, or refuses at once
//! in a probe.
//!
//! - The kernel folds the state of each tool with
//!   [`fold_pending`](super::kernel::fold_pending). It keeps at most
//!   [`MAX_PENDING`](super::kernel::MAX_PENDING) entries, and an overflow
//!   sets a sticky flag that only a `ClearAll` clears (V16).
//! - Each entry has its own signal, [`reconcile_signal`]. A person answers
//!   it with a [`ReconcileAnswer`]. Before it decides the next call of a
//!   tool, the workflow drains each name of [`answer_signals`] and folds
//!   each payload with [`answer`].
//! - [`pending_decision`] applies the kernel [`gate`](super::kernel::gate)
//!   to the decision of the call (V14). An approval releases one call and
//!   never resolves an entry.
//!
//! The gate keys on the tool name, not on the target or the arguments
//! (option O8). One changed word would defeat an argument check.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::kernel::{self, Gate, PendingEvent, PendingTool};
use super::wire::{OutcomeKind, UnknownCause};
use crate::policy::ToolDecision;
use crate::reserved::TOOL_RECONCILE_PREFIX;

/// The search attribute of a run whose pending map holds a tool (issue
/// #3026).
///
/// Its value is `true` while the map holds a tool, an overflow flag or an
/// ask-once state included. The key goes when the map is empty. Workflow
/// code cannot read its own search attributes, so an operator lists the
/// runs that hold an entry by this key. Do not roll a worker back below
/// phase 2 while a running run carries it.
pub const UNKNOWN_OUTCOME_ATTR: &str = "agent_unknown_outcome";

/// The prefix of every reconcile answer signal name, with no colon.
///
/// [`reconcile_signal`] builds each name under it. The full prefix, colon
/// included, is reserved, so no generic signal ingress delivers it.
pub const SIGNAL_TOOL_RECONCILE: &str = "tool_reconcile";

/// The signal name that answers one call with an unresolved outcome.
///
/// `round` and `position` place the call in the run tree, as for an
/// approval. `call_id` names the call, so an operator can read it from the
/// name. The name is unique over the life of the tree, because the round
/// count of a tree never goes back.
#[must_use]
pub fn reconcile_signal(round: u32, position: usize, call_id: &str) -> String {
    format!("{TOOL_RECONCILE_PREFIX}{round}:{position}:{call_id}")
}

/// What a person, or an operator, says about a call with an unresolved
/// outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReconcileVerdict {
    /// The call took effect. Its entry goes.
    Landed,
    /// The call did not take effect. Its entry goes, but a person applies
    /// no fence. So the next call of the tool still asks once.
    NotLanded,
    /// Lift every entry of the tool and its overflow flag. Send it on the
    /// signal of any entry of the tool, or of the call that overflowed.
    /// The next call of the tool still asks once.
    ClearAll,
    /// A verdict that this binary does not know. It changes nothing.
    #[serde(other)]
    Unknown,
}

/// The payload of a [`reconcile_signal`] (issue #3024).
///
/// One type serves the answer route and the workflow. The `reconcile`
/// answer route of issue #3029 stamps `answered_by` from its audit actor,
/// and overwrites a value that the client sent. An embedder that sends the
/// signal through the engine sets it itself.
///
/// ```
/// use autumn_harvest_agent::reversibility::{ReconcileAnswer, ReconcileVerdict};
///
/// let answer = ReconcileAnswer::new(ReconcileVerdict::Landed).answered_by("ops");
/// let wire = serde_json::to_value(&answer).unwrap();
/// assert_eq!(wire, serde_json::json!({"verdict": "landed", "answered_by": "ops"}));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ReconcileAnswer {
    /// What the answer says.
    pub verdict: ReconcileVerdict,
    /// The actor that answered. The answer route sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_by: Option<String>,
}

impl ReconcileAnswer {
    /// An answer of `verdict` with no actor.
    #[must_use]
    pub const fn new(verdict: ReconcileVerdict) -> Self {
        Self {
            verdict,
            answered_by: None,
        }
    }

    /// The same answer, stamped with the actor `answered_by`.
    #[must_use]
    pub fn answered_by(mut self, answered_by: impl Into<String>) -> Self {
        self.answered_by = Some(answered_by.into());
        self
    }
}

/// One call of a tool whose outcome stays unresolved.
///
/// A durable agent stores it in `AgentState.unresolved` (issue #3025). An
/// unknown field is ignored, so a later field reads as absent on this
/// binary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Unresolved {
    /// The [`reconcile_signal`] of the call.
    pub signal: String,
    /// The step of the call in its run.
    pub step: u32,
    /// The id of the call.
    pub call_id: String,
    /// Why the outcome is unknown.
    pub cause: UnknownCause,
}

/// The pending state of one tool.
pub type Pending = PendingTool<Unresolved>;

/// The pending state of each tool of a run tree, by tool name.
///
/// A tool with no entry, no flag and no `ask_once` has no key, so an
/// empty map means that no call is gated. A durable agent carries it in
/// `AgentState.unresolved` (issue #3025).
pub type Unresolveds = BTreeMap<String, Pending>;

/// The stored form of a [`PendingTool`], as it is written (issue #3025).
///
/// Each part that holds nothing is left out, so a state that gates once
/// writes `{"ask_once": true}`. The kernel type has no serde of its own,
/// because Verus checks a copy of it.
#[derive(Serialize)]
struct StoredRef<'a, E> {
    #[serde(skip_serializing_if = "<[E]>::is_empty")]
    entries: &'a [E],
    #[serde(skip_serializing_if = "is_false")]
    overflowed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    overflow_signal: Option<&'a E>,
    #[serde(skip_serializing_if = "is_false")]
    ask_once: bool,
}

/// The stored form of a [`PendingTool`], as it is read. A missing part
/// reads as empty, and an unknown field is ignored.
#[derive(Deserialize)]
struct Stored<E> {
    #[serde(default = "Vec::new")]
    entries: Vec<E>,
    #[serde(default)]
    overflowed: bool,
    #[serde(default = "Option::default")]
    overflow_signal: Option<E>,
    #[serde(default)]
    ask_once: bool,
}

/// Whether `value` is false. A serde skip predicate.
#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_false(value: &bool) -> bool {
    !*value
}

impl<E: Serialize> Serialize for PendingTool<E> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        StoredRef {
            entries: &self.entries,
            overflowed: self.overflowed,
            overflow_signal: self.overflow_signal.as_ref(),
            ask_once: self.ask_once,
        }
        .serialize(serializer)
    }
}

impl<'de, E: Deserialize<'de>> Deserialize<'de> for PendingTool<E> {
    /// Read a stored state. A state over the bound keeps its gate: the
    /// first [`MAX_PENDING`](kernel::MAX_PENDING) entries stay. The next
    /// entry becomes the overflow entry when the state holds none, and the
    /// overflow flag is set, as the fold would set it (V16).
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let Stored {
            mut entries,
            mut overflowed,
            mut overflow_signal,
            ask_once,
        } = Stored::deserialize(deserializer)?;
        if entries.len() > kernel::MAX_PENDING {
            let mut over = entries.split_off(kernel::MAX_PENDING).into_iter();
            overflowed = true;
            overflow_signal = overflow_signal.or_else(|| over.next());
        }
        Ok(Self {
            entries,
            overflowed,
            overflow_signal,
            ask_once,
        })
    }
}

/// The value of [`UNKNOWN_OUTCOME_ATTR`] for `map` (issue #3026).
///
/// It is `true` while the map holds a tool, and `None` when it is empty.
/// An upsert of `None` removes the key.
pub fn marker(map: &Unresolveds) -> Option<Value> {
    (!map.is_empty()).then_some(Value::Bool(true))
}

/// Add the merged outcome of a call of `tool` to `map`.
///
/// `kind` is the kind that the workflow read, after any reconcile. Only an
/// `Unknown` kind under `Enforce` adds an entry ([`kernel::pends`]).
pub fn note(
    map: &mut Unresolveds,
    tool: &str,
    kind: OutcomeKind,
    mode: super::RevMode,
    entry: Unresolved,
) {
    if !kernel::pends(kind, mode) {
        return;
    }
    fold(map, tool, PendingEvent::Outcome { kind, mode, entry });
}

/// Add the outcome of a call of `tool` to the shadow pending set `map`
/// of a `Shadow` run (issue #3028).
///
/// The set folds as the pending state of `Enforce` would fold it, with
/// the same kernel fold and the same bound. It never gates a call, and
/// no store keeps it. No answer reaches it, because a `Shadow` run drains
/// no signal. So it is an upper bound of the `Enforce` state: a reconcile
/// could lift an entry that it keeps.
pub fn note_shadow(map: &mut Unresolveds, tool: &str, kind: OutcomeKind, entry: Unresolved) {
    note(map, tool, kind, super::RevMode::Enforce, entry);
}

/// Whether the state of `tool` in `map` gates its next call: an entry,
/// the overflow flag or `ask_once` remains.
pub fn gates(map: &Unresolveds, tool: &str) -> bool {
    map.get(tool).is_some_and(kernel::gates)
}

/// Fold an approval of one call of `tool` into `map`. It clears
/// `ask_once` only, so each entry and the overflow flag stay.
pub fn approve(map: &mut Unresolveds, tool: &str) {
    if map.contains_key(tool) {
        fold(map, tool, PendingEvent::Approved);
    }
}

/// Fold `event` into the state of `tool` with the kernel fold. A state
/// that gates nothing loses its key.
fn fold(map: &mut Unresolveds, tool: &str, event: PendingEvent<Unresolved>) {
    let state = kernel::fold_pending(map.remove(tool).unwrap_or_default(), event);
    if state != Pending::default() {
        map.insert(tool.to_owned(), state);
    }
}

/// The answer signals of `tool`, in the order that the workflow drains
/// them. The signal of each entry comes first, then the signal of the call
/// that overflowed. The workflow drains each name once, with every payload
/// that it holds, and folds each payload with [`answer`].
pub fn answer_signals(map: &Unresolveds, tool: &str) -> Vec<String> {
    map.get(tool).map_or_else(Vec::new, |state| {
        state
            .entries
            .iter()
            .chain(state.overflow_signal.as_ref())
            .map(|entry| entry.signal.clone())
            .collect()
    })
}

/// Fold one `payload` that arrived on the answer signal `name` of `tool`.
///
/// - A readable `Landed` or `NotLanded` lifts the entry of its own signal.
///   On the overflow signal it lifts nothing.
/// - A `ClearAll` on any of these names lifts the whole state of the tool.
/// - An unreadable payload, or an unknown verdict, changes nothing.
///
/// An entry is found by its signal name, never by a count. A late answer
/// for an entry that is gone therefore matches no other entry.
pub fn answer(map: &mut Unresolveds, tool: &str, name: &str, payload: Value) {
    if let Some(state) = map.get(tool) {
        let event = answer_event(state, name, payload);
        fold(map, tool, event);
    }
}

/// The pending event of one payload on the signal `name`.
fn answer_event(state: &Pending, name: &str, payload: Value) -> PendingEvent<Unresolved> {
    let Ok(answer) = serde_json::from_value::<ReconcileAnswer>(payload) else {
        return PendingEvent::Unreadable;
    };
    let at = state.entries.iter().position(|entry| entry.signal == name);
    match (answer.verdict, at) {
        (ReconcileVerdict::Landed, Some(at)) => PendingEvent::Answered { at, landed: true },
        (ReconcileVerdict::NotLanded, Some(at)) => PendingEvent::Answered { at, landed: false },
        (ReconcileVerdict::ClearAll, _) => PendingEvent::ClearAll,
        (ReconcileVerdict::Landed | ReconcileVerdict::NotLanded | ReconcileVerdict::Unknown, _) => {
            PendingEvent::Unreadable
        }
    }
}

/// The decision of a call of `tool` after the pending gate (V14).
///
/// With nothing pending the decision stays. Otherwise the kernel
/// [`gate`](kernel::gate) answers:
///
/// - In a probe the call refuses at once, because nobody answers a probe.
/// - Elsewhere a Deny stays a Deny. An Allow and an Ask become an Ask. The
///   pending text leads the reason, so the reason cut of a notice keeps
///   the signal name.
pub fn pending_decision(
    decision: ToolDecision,
    state: Option<&Pending>,
    tool: &str,
    probe: bool,
) -> ToolDecision {
    let Some(state) = state.filter(|state| kernel::gates(*state)) else {
        return decision;
    };
    let before = match decision {
        ToolDecision::Allow => Gate::Allow,
        ToolDecision::RequireApproval { .. } => Gate::Ask,
        ToolDecision::Deny { .. } => Gate::Deny,
    };
    let text = reason(state, tool);
    match (kernel::gate(before, true, probe), decision) {
        (_, deny @ ToolDecision::Deny { .. }) => deny,
        (Gate::Deny, _) => ToolDecision::Deny {
            reason: format!("{text}; a probe cannot wait for a person"),
        },
        (_, ToolDecision::RequireApproval { reason }) => ToolDecision::RequireApproval {
            reason: format!("{text}; {reason}"),
        },
        (_, ToolDecision::Allow) => ToolDecision::RequireApproval { reason: text },
    }
}

/// The reason that names why `tool` is gated.
///
/// An entry names the signal and the oldest call. An overflow names the
/// signal that takes a `ClearAll`. With neither, an answer with no fence
/// left the tool to ask once. The signal comes first, so the reason cut of
/// a notice keeps it with a long tool name or call id.
fn reason(state: &Pending, tool: &str) -> String {
    let overflow = state.overflow_signal.as_ref().filter(|_| state.overflowed);
    match (state.entries.first(), overflow) {
        (Some(entry), _) => {
            let more = match state.entries.len() - 1 {
                0 => String::new(),
                1 => " and 1 more".to_owned(),
                n => format!(" and {n} more"),
            };
            format!(
                "pending: answer {} to lift this gate; an earlier {tool} call {} at step {} {} \
                 and may have taken effect{more}",
                entry.signal,
                entry.call_id,
                entry.step,
                cause_text(entry.cause),
            )
        }
        (None, Some(overflow)) => format!(
            "pending: only an operator ClearAll on {} lifts this gate; \
             more than {} {tool} calls had an unknown outcome",
            overflow.signal,
            kernel::MAX_PENDING,
        ),
        (None, None) => format!(
            "pending: a person answered an unknown outcome of {tool} with no readback, \
             so this call asks once"
        ),
    }
}

/// What happened to a call, by the cause of its unknown outcome.
const fn cause_text(cause: UnknownCause) -> &'static str {
    match cause {
        UnknownCause::Timeout => "timed out",
        UnknownCause::ToolError => "failed",
        UnknownCause::Rerun => "started again",
        UnknownCause::Interrupted => "was interrupted",
        UnknownCause::Other => "ended",
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        Pending, ReconcileAnswer, ReconcileVerdict, UNKNOWN_OUTCOME_ATTR, Unresolved, Unresolveds,
        answer, answer_signals, approve, marker, note, pending_decision, reconcile_signal,
    };
    use crate::policy::ToolDecision;
    use crate::reserved::{TOOL_RECONCILE_PREFIX, reserved_signal_prefix};
    use crate::reversibility::kernel::{MAX_PENDING, gates};
    use crate::reversibility::{OutcomeKind, RevMode, UnknownCause};

    const SEND: &str = "send_x";

    fn entry(round: u32) -> Unresolved {
        let call_id = format!("c{round}");
        Unresolved {
            signal: reconcile_signal(round, 0, &call_id),
            step: round,
            call_id,
            cause: UnknownCause::Timeout,
        }
    }

    /// A map with an `Unknown` outcome of `send_x` for each round of
    /// `rounds`, under `Enforce`.
    fn unknowns(rounds: std::ops::Range<u32>) -> Unresolveds {
        let mut map = Unresolveds::new();
        for round in rounds {
            note(
                &mut map,
                SEND,
                OutcomeKind::Unknown,
                RevMode::Enforce,
                entry(round),
            );
        }
        map
    }

    /// Drain `map` against the signals of `sent`, a list of name and
    /// payload, as the workflow does.
    fn drained(mut map: Unresolveds, sent: &[(String, serde_json::Value)]) -> Unresolveds {
        let names = answer_signals(&map, SEND);
        let mut unique = names.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(names.len(), unique.len(), "each name is drained once");
        for name in names {
            for (_, payload) in sent.iter().filter(|(to, _)| *to == name) {
                answer(&mut map, SEND, &name, payload.clone());
            }
        }
        map
    }

    #[test]
    fn a_reconcile_signal_is_a_reserved_name() {
        let name = reconcile_signal(3, 1, "toolu_9");
        assert_eq!(name, "tool_reconcile:3:1:toolu_9");
        assert_eq!(reserved_signal_prefix(&name), Some(TOOL_RECONCILE_PREFIX));
        assert!(name.starts_with(super::SIGNAL_TOOL_RECONCILE));
    }

    #[test]
    fn an_answer_has_a_fixed_wire_shape() {
        for (verdict, wire) in [
            (ReconcileVerdict::Landed, "landed"),
            (ReconcileVerdict::NotLanded, "not_landed"),
            (ReconcileVerdict::ClearAll, "clear_all"),
        ] {
            let answer = ReconcileAnswer::new(verdict);
            assert_eq!(
                serde_json::to_value(&answer).unwrap(),
                json!({"verdict": wire})
            );
            let stamped = answer.answered_by("ops");
            let back: ReconcileAnswer =
                serde_json::from_value(json!({"verdict": wire, "answered_by": "ops"})).unwrap();
            assert_eq!(back, stamped);
        }
        let later: ReconcileAnswer =
            serde_json::from_value(json!({"verdict": "rolled_back"})).unwrap();
        assert_eq!(later.verdict, ReconcileVerdict::Unknown);
        assert!(serde_json::from_value::<ReconcileAnswer>(json!({"answered_by": "ops"})).is_err());
        assert!(serde_json::from_value::<ReconcileAnswer>(json!("landed")).is_err());
    }

    /// V16 on the shipped fold: only `Unknown` under `Enforce` adds an
    /// entry, and a tool with nothing pending keeps no key.
    #[test]
    fn only_an_unknown_outcome_under_enforce_adds_an_entry() {
        for mode in [RevMode::Off, RevMode::Shadow, RevMode::Enforce] {
            for kind in [
                OutcomeKind::NoEffect,
                OutcomeKind::Effect,
                OutcomeKind::AwaitingAuthorization,
                OutcomeKind::Unknown,
            ] {
                let mut map = Unresolveds::new();
                note(&mut map, SEND, kind, mode, entry(0));
                let added = kind == OutcomeKind::Unknown && mode == RevMode::Enforce;
                assert_eq!(map.contains_key(SEND), added, "{mode:?} {kind:?}");
            }
        }
    }

    #[test]
    fn the_fifth_unknown_overflows_and_keeps_its_signal() {
        let map = unknowns(0..5);
        let state = &map[SEND];
        assert_eq!(state.entries.len(), MAX_PENDING);
        assert!(state.overflowed);
        assert_eq!(state.overflow_signal.as_ref(), Some(&entry(4)));
    }

    #[test]
    fn a_readable_answer_lifts_only_its_own_entry() {
        let map = drained(
            unknowns(0..3),
            &[(reconcile_signal(1, 0, "c1"), json!({"verdict": "landed"}))],
        );
        let state = &map[SEND];
        let left: Vec<&str> = state.entries.iter().map(|e| e.call_id.as_str()).collect();
        assert_eq!(left, ["c0", "c2"]);
        assert!(!state.ask_once);
    }

    /// Lesson (b) of phase 1: the drain finds an entry by its name. Two
    /// answers in one drain each lift their own entry, after the first
    /// removal moved the second.
    #[test]
    fn two_answers_in_one_drain_each_find_their_entry() {
        let map = drained(
            unknowns(0..3),
            &[
                (reconcile_signal(0, 0, "c0"), json!({"verdict": "landed"})),
                (reconcile_signal(2, 0, "c2"), json!({"verdict": "landed"})),
            ],
        );
        let left: Vec<&str> = map[SEND]
            .entries
            .iter()
            .map(|e| e.call_id.as_str())
            .collect();
        assert_eq!(left, ["c1"]);
    }

    #[test]
    fn an_unreadable_answer_keeps_the_entry() {
        for payload in [
            json!("landed"),
            json!({"verdict": "maybe"}),
            json!({"answered_by": "ops"}),
        ] {
            let map = drained(
                unknowns(0..1),
                &[(reconcile_signal(0, 0, "c0"), payload.clone())],
            );
            assert_eq!(map[SEND].entries, vec![entry(0)], "{payload}");
        }
    }

    #[test]
    fn a_person_not_landed_lifts_the_entry_and_asks_once() {
        let mut map = drained(
            unknowns(0..1),
            &[(
                reconcile_signal(0, 0, "c0"),
                json!({"verdict": "not_landed"}),
            )],
        );
        let state = &map[SEND];
        assert_eq!(state.entries, Vec::<Unresolved>::new());
        assert!(state.ask_once);
        assert!(gates(state));
        approve(&mut map, SEND);
        assert!(map.is_empty(), "the approval clears ask_once: {map:?}");
    }

    /// Four answers leave the overflow flag. A `Landed` on the overflow
    /// signal lifts nothing. Only a `ClearAll` lifts the flag, and it
    /// leaves `ask_once`.
    #[test]
    fn only_clear_all_lifts_the_overflow_flag() {
        let landed: Vec<_> = (0..4)
            .map(|round| {
                (
                    reconcile_signal(round, 0, &format!("c{round}")),
                    json!({"verdict": "landed"}),
                )
            })
            .chain([(reconcile_signal(4, 0, "c4"), json!({"verdict": "landed"}))])
            .collect();
        let map = drained(unknowns(0..5), &landed);
        let state = &map[SEND];
        assert_eq!(state.entries, Vec::<Unresolved>::new());
        assert!(state.overflowed);
        assert!(gates(state));
        let map = drained(
            map,
            &[(
                reconcile_signal(4, 0, "c4"),
                json!({"verdict": "clear_all"}),
            )],
        );
        let state = &map[SEND];
        assert!(!state.overflowed);
        assert_eq!(state.overflow_signal, None);
        assert!(state.ask_once);
    }

    #[test]
    fn an_approval_never_lifts_an_entry() {
        let mut map = unknowns(0..2);
        approve(&mut map, SEND);
        assert_eq!(map[SEND].entries.len(), 2);
        approve(&mut map, "other");
        assert!(!map.contains_key("other"));
    }

    /// V14 on the shipped decision: a Deny stays, an Allow and an Ask ask,
    /// and a probe refuses at once.
    #[test]
    fn the_pending_gate_asks_or_refuses_in_a_probe() {
        let map = unknowns(0..1);
        let state = map.get(SEND);
        let signal = reconcile_signal(0, 0, "c0");
        let deny = ToolDecision::Deny {
            reason: "policy".to_owned(),
        };
        for probe in [false, true] {
            assert_eq!(pending_decision(deny.clone(), state, SEND, probe), deny);
        }
        match pending_decision(ToolDecision::Allow, state, SEND, false) {
            ToolDecision::RequireApproval { reason } => {
                assert!(reason.starts_with("pending: "), "{reason}");
                assert!(reason.contains(&signal), "{reason}");
                assert!(reason.contains("c0"), "{reason}");
            }
            other => panic!("{other:?}"),
        }
        let asked = ToolDecision::RequireApproval {
            reason: "the table asks".to_owned(),
        };
        match pending_decision(asked, state, SEND, false) {
            ToolDecision::RequireApproval { reason } => {
                assert!(reason.starts_with("pending: "), "{reason}");
                assert!(reason.ends_with("; the table asks"), "{reason}");
            }
            other => panic!("{other:?}"),
        }
        for decision in [
            ToolDecision::Allow,
            ToolDecision::RequireApproval {
                reason: "the table asks".to_owned(),
            },
        ] {
            match pending_decision(decision, state, SEND, true) {
                ToolDecision::Deny { reason } => {
                    assert!(reason.contains(&signal), "{reason}");
                    assert!(reason.contains("probe"), "{reason}");
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// The reason cut of a notice keeps the signal. The tool name and the
    /// call id are long, and a reason of the table follows the signal.
    #[test]
    fn the_notice_cut_keeps_the_signal() {
        use crate::harness::{REASON_CUT_BYTES, cut_bytes};
        let tool = "t".repeat(64);
        let id = "toolu_".to_owned() + "x".repeat(58).as_str();
        let signal = reconcile_signal(u32::MAX, usize::MAX, &id);
        let mut map = Unresolveds::new();
        let entry = Unresolved {
            signal: signal.clone(),
            step: u32::MAX,
            call_id: id,
            cause: UnknownCause::Interrupted,
        };
        note(
            &mut map,
            &tool,
            OutcomeKind::Unknown,
            RevMode::Enforce,
            entry,
        );
        let asked = ToolDecision::RequireApproval {
            reason: "x".repeat(512),
        };
        match pending_decision(asked, map.get(&tool), &tool, false) {
            ToolDecision::RequireApproval { reason } => {
                let cut = cut_bytes(reason, REASON_CUT_BYTES);
                assert!(cut.contains(&signal), "{cut}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn nothing_pending_keeps_the_decision() {
        let decision = ToolDecision::Allow;
        assert_eq!(
            pending_decision(decision.clone(), None, SEND, true),
            decision
        );
        let idle = Pending::default();
        assert_eq!(
            pending_decision(decision.clone(), Some(&idle), SEND, true),
            decision
        );
    }

    /// The reason names the overflow signal once the entries are gone, and
    /// says that the call asks once after a `ClearAll`.
    #[test]
    fn the_reason_follows_the_state() {
        let reason = |map: &Unresolveds| match pending_decision(
            ToolDecision::Allow,
            map.get(SEND),
            SEND,
            false,
        ) {
            ToolDecision::RequireApproval { reason } => reason,
            other => panic!("{other:?}"),
        };
        let all = unknowns(0..5);
        assert!(reason(&all).contains("and 3 more"), "{}", reason(&all));
        let answers: Vec<_> = (0..4)
            .map(|round| {
                (
                    reconcile_signal(round, 0, &format!("c{round}")),
                    json!({"verdict": "landed"}),
                )
            })
            .collect();
        let overflow = drained(all, &answers);
        let text = reason(&overflow);
        assert!(text.contains("ClearAll"), "{text}");
        assert!(text.contains(&reconcile_signal(4, 0, "c4")), "{text}");
        let cleared = drained(
            overflow,
            &[(
                reconcile_signal(4, 0, "c4"),
                json!({"verdict": "clear_all"}),
            )],
        );
        assert!(
            reason(&cleared).contains("asks once"),
            "{}",
            reason(&cleared)
        );
    }

    /// Issue #3025. The stored form of a state writes only what it holds,
    /// and decodes to the same state. A state with each part round trips.
    #[test]
    fn a_stored_state_round_trips_and_writes_only_what_it_holds() {
        let all = unknowns(0..5);
        let wire = serde_json::to_value(&all).unwrap();
        let state = &wire[SEND];
        assert_eq!(state["entries"].as_array().map(Vec::len), Some(MAX_PENDING));
        assert_eq!(state["overflowed"], json!(true));
        assert_eq!(
            state["overflow_signal"],
            json!({
                "signal": reconcile_signal(4, 0, "c4"),
                "step": 4,
                "call_id": "c4",
                "cause": "timeout",
            })
        );
        assert!(state.get("ask_once").is_none(), "{state}");
        let back: Unresolveds = serde_json::from_value(wire).unwrap();
        assert_eq!(back, all);

        let mut once = unknowns(0..1);
        answer(
            &mut once,
            SEND,
            &reconcile_signal(0, 0, "c0"),
            json!({"verdict": "not_landed"}),
        );
        let wire = serde_json::to_value(&once).unwrap();
        assert_eq!(wire, json!({SEND: {"ask_once": true}}));
        let back: Unresolveds = serde_json::from_value(wire).unwrap();
        assert_eq!(back, once);
    }

    /// Issue #3025. A stored state over the bound keeps its gate. The
    /// first [`MAX_PENDING`] entries stay, and the rest set the overflow
    /// flag, as the fold would (V16). An unknown field is ignored.
    #[test]
    fn a_stored_state_over_the_bound_keeps_its_gate() {
        let entries: Vec<_> = (0..6)
            .map(|round| serde_json::to_value(entry(round)).unwrap())
            .collect();
        let wire = json!({"entries": entries, "later": 1});
        let state: Pending = serde_json::from_value(wire).unwrap();
        assert_eq!(state.entries, (0..4).map(entry).collect::<Vec<_>>());
        assert!(state.overflowed);
        assert_eq!(state.overflow_signal, Some(entry(4)));
        assert!(gates(&state));

        let empty: Pending = serde_json::from_value(json!({})).unwrap();
        assert_eq!(empty, Pending::default());
    }

    /// Issue #3026. The attribute is `true` while the map holds a tool,
    /// the overflow flag and the ask-once state included. An empty map
    /// removes it. The key is a valid search attribute key.
    #[test]
    fn the_marker_follows_the_map() {
        assert_eq!(UNKNOWN_OUTCOME_ATTR, "agent_unknown_outcome");
        assert!(
            UNKNOWN_OUTCOME_ATTR.len() <= 64
                && UNKNOWN_OUTCOME_ATTR
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        );
        assert_eq!(marker(&Unresolveds::new()), None);
        let mut map = unknowns(1..6);
        assert_eq!(marker(&map), Some(json!(true)));
        for round in 1..=4 {
            answer(
                &mut map,
                SEND,
                &reconcile_signal(round, 0, &format!("c{round}")),
                json!({"verdict": "landed"}),
            );
        }
        assert!(map[SEND].entries.is_empty() && map[SEND].overflowed);
        assert_eq!(marker(&map), Some(json!(true)), "the flag holds it");
        let overflow = map[SEND].overflow_signal.clone().unwrap().signal;
        answer(&mut map, SEND, &overflow, json!({"verdict": "clear_all"}));
        assert!(map[SEND].ask_once);
        assert_eq!(marker(&map), Some(json!(true)), "the ask-once state");
        approve(&mut map, SEND);
        assert_eq!(marker(&map), None, "the approval empties the map");
    }
}
