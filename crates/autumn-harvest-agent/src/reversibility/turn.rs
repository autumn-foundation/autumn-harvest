//! The reversibility read of one model turn (issue #2999).
//!
//! Section 1.4 of `docs/design/DESIGN-2972.md` holds the policy table and
//! its final rule. Section 1.3 holds the vocab clamp.
//!
//! The model-turn activity and the workflow each read a turn once:
//!
//! - The activity records the class of each call with [`recorded_class`].
//!   It clamps the declared class with the kernel clamp, then clamps each
//!   value to the vocab of the run.
//! - The activity adds the table as its own layer with [`with_table`]. Under
//!   `Shadow` the decision stays the app decision. Under `Enforce` the
//!   stricter answer wins, and on a tie the app decision stays.
//! - The workflow reads the record with [`read_turn`]. It counts each call
//!   and each would-be Ask or Deny of the table. Under `Enforce` it also
//!   gates the calls that it runs itself, and denies each call of a turn
//!   with no classes.
//!
//! The activity decides the waiver of each call with [`waived`], on its own
//! clock, and records the index in `ModelTurn.waived` (issue #3001).
//!
//! The table answer depends on recorded data only: the class, the waiver
//! indexes of the turn and `attended`. So the workflow computes the same
//! answer as the activity, and replay gives the same counts.

use autumn_harvest::time::Timestamp;

use super::kernel::{self, Gate, Gated};
use super::{
    Basis, CallClass, Fence, RevCounters, RevMode, RevRun, Reversibility, Waiver, declared_class,
    demoted_class, waiver_live,
};
use crate::harness::strictest;
use crate::policy::ToolDecision;
use crate::tool::{Tool, ToolEffect};
use crate::types::ModelTurn;

/// The reason of the `Enforce` denial of a call whose turn recorded no
/// classes. An old model-turn worker drops the reversibility input, so a
/// new turn of the same call is classified.
pub const UNCLASSIFIED: &str =
    "the turn recorded no reversibility class for this call; call the tool again";

/// The reason that the workflow gives a call with no recorded decision.
pub const NO_DECISION: &str = "no recorded decision";

/// The reason of the `Enforce` denial of the receiver rule (issue #3007).
/// A run with a read-only mandate refuses each `Internal` call that is not
/// Local.
pub const RECEIVER_READ_ONLY: &str = "this run may only read data";

/// The reason of the `Enforce` denial of the speculative rule (issue
/// #3008). A draw or a probe may only dispatch a call whose change the
/// harness discards.
pub const SPECULATIVE: &str = "a draw or a probe may only run a call that it can discard";

/// The run rules: term 3 of the final rule of the policy table (hub
/// section 1.4).
///
/// Each rule reads a recorded fact of the run, so the workflow computes the
/// same answer on replay.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunRules {
    /// The `read_only` flag of the task mandate. The receiver rule reads it
    /// (issue #3007).
    pub read_only_mandate: bool,
    /// The run is a draw or a probe. The speculative rule reads it (issue
    /// #3008).
    pub speculative: bool,
}

/// The modifiers of a table cell that the turn records.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Modifiers {
    /// A live waiver lowered the gated cell of the call. The activity
    /// decides it with [`waived`] and records it in `ModelTurn.waived`.
    pub waived: bool,
    /// A person attends the task.
    pub attended: bool,
    /// Phase 3 acts in the run (`RevRun::acts`), so its recorder applied the lift
    /// (issue #3052). The cell then reads the recorded class as the bound,
    /// with no second clamp.
    pub lifted: bool,
}

/// The class that the model-turn activity records for a call to `tool`.
/// `None` is an unknown tool, which records `(External, Irreversible)`.
///
/// The bound is the declared class after the kernel clamp. When the clamp
/// raises it, `declared` keeps the declaration for the counters. Each value
/// is then clamped to `vocab`. It is [`recorded_class_in`] with no lift.
pub fn recorded_class(tool: Option<&dyn Tool>, vocab: u32) -> CallClass {
    recorded_class_in(tool, vocab, false)
}

/// The class that an activity records for a call to `tool`, under the lift
/// of phase 3 when `lift` holds (issue #3052).
///
/// `lift` holds in a run where phase 3 acts, on a worker whose
/// undo window is above zero. A window of zero keeps the clamp.
///
/// - Without the lift the bound is the class after [`kernel::clamp`].
/// - With it the bound is the class after [`kernel::lift`]. A class below
///   `Irreversible` counts when the harness holds the undo, or when the
///   tool compensates. Any other class reads as `Irreversible`.
/// - A compensable target outside the workspace is `Clean` only with a
///   remote fence that its capture can bind ([`kernel::fenced_class`]).
///   Otherwise it reads as `Residue`.
/// - A kept class below `Irreversible` is a C step, never an R step. So the
///   class records no R eligibility. The memory store tool leaves the
///   trusted R list this way (phase 0 record, section 5.4).
///
/// When the bound differs from the declaration, `declared` keeps the
/// declaration for the counters. Each value is then clamped to `vocab`.
pub fn recorded_class_in(tool: Option<&dyn Tool>, vocab: u32, lift: bool) -> CallClass {
    let Some(tool) = tool else {
        return emit_class(
            CallClass::new(
                ToolEffect::External,
                Reversibility::Irreversible,
                Basis::Declared,
            ),
            vocab,
        );
    };
    let mut class = declared_class(tool);
    let verified = kernel::verified(&class.basis);
    let bound = if lift {
        let compensable = tool.compensates();
        let kept = kernel::lift(class.class, verified, compensable);
        let remote = compensable && !verified && !tool.uses_workspace();
        let fence = if tool.captures() {
            tool.fence()
        } else {
            Fence::None
        };
        let bound = if remote {
            kernel::fenced_class(kept, fence)
        } else {
            kept
        };
        if bound.rank() < Reversibility::Irreversible.rank() {
            class.retriable = false;
        }
        bound
    } else {
        kernel::clamp(class.class, verified)
    };
    if bound != class.class {
        class.declared = Some(class.class);
        class.class = bound;
    }
    emit_class(class, vocab)
}

/// Clamp each value of `class` to `vocab` (hub section 1.3).
///
/// The class and the declared class go through [`kernel::emit`]. A basis
/// outside the vocab becomes `Declared`, the least trusted known basis.
/// Each phase 0 basis has vocab index 1. A declared class equal to the
/// bound is written as `None`.
pub fn emit_class(mut class: CallClass, vocab: u32) -> CallClass {
    class.class = kernel::emit(class.class, vocab);
    class.declared = class
        .declared
        .map(|declared| kernel::emit(declared, vocab))
        .filter(|declared| *declared != class.class);
    if !basis_inside(&class.basis, vocab) {
        class.basis = Basis::Declared;
    }
    class
}

/// Whether `basis` is inside the vocab `vocab`. `Declared` is inside every
/// vocab, as `Irreversible` is. `Unknown` is inside none.
const fn basis_inside(basis: &Basis, vocab: u32) -> bool {
    match basis {
        Basis::HarnessVerified | Basis::CapabilityDerived | Basis::Probed { .. } => vocab >= 1,
        Basis::Declared => true,
        Basis::Unknown => false,
    }
}

/// Whether each value of a recorded class is known and inside `vocab`.
fn known(class: &CallClass, vocab: u32) -> bool {
    kernel::inside(class.class, vocab)
        && class
            .declared
            .is_none_or(|declared| kernel::inside(declared, vocab))
        && basis_inside(&class.basis, vocab)
}

/// Term 1 of the final rule: the table cell of `class` after the modifiers.
///
/// Phase 1 has no operator Deny of a cell, so the term never denies yet.
pub const fn table_term(class: &CallClass, modifiers: Modifiers) -> Gate {
    kernel::cell_gate(
        kernel::gated_in(Some(class), modifiers.lifted),
        !modifiers.waived,
        !modifiers.attended,
        false,
    )
}

/// Whether a live waiver of `waivers` lowered the cell of a call of class
/// `class` (issues #3001 and #3058, hub section 1.4).
///
/// The call goes to the tool whose live key is `key`.
///
/// - `key` is [`live_key`](super::live_key) of the registered tool. It is
///   `None` for an unknown tool, and for an imported tool with no live
///   entry digest. Neither matches a waiver.
/// - A `native` waiver matches only a compiled-in tool. An `mcp` waiver
///   matches only the exact server, tool and live entry digest.
/// - A waiver lowers only its own exact gated cell, after the `ReadOnly`
///   fold and the basis clamp.
/// - `now` is the clock of the model-turn activity. The workflow reads the
///   recorded answer, so replay never reads a clock.
/// - The answer is true only when the waiver changes term 1 from Ask to
///   Allow. So `attended` that already lowers a cell leaves no index.
/// - `lifted` holds in a run where phase 3 acts. The cell then
///   reads the recorded class as the bound (issue #3052).
pub fn waived(
    key: Option<&str>,
    class: &CallClass,
    waivers: &[Waiver],
    (attended, lifted): (bool, bool),
    now: Timestamp,
) -> bool {
    let gated = kernel::gated_in(Some(class), lifted);
    let matched = key.is_some_and(|key| {
        waivers
            .iter()
            .any(|waiver| waiver_live(waiver, now) && waiver.matches(key, gated))
    });
    let without = Modifiers {
        waived: false,
        attended,
        lifted,
    };
    let with = Modifiers {
        waived: true,
        attended,
        lifted,
    };
    matched && table_term(class, without) == Gate::Ask && table_term(class, with) == Gate::Allow
}

/// The decision of the table layer for `gate` at the cell of `class`.
///
/// The reason names the gated cell. The workflow compares a recorded
/// `Enforce` decision with it to tell whether the table added the load.
///
/// The article goes before the scope name, so an `internal` or `external`
/// cell reads "an" (issue #3030). Only an `Enforce` turn records this text.
/// No released ceiling allows `Enforce`, so no stored history holds the old
/// text.
///
/// `lifted` holds in a run where phase 3 acts, so the reason
/// names the recorded bound (issue #3052).
pub fn table_decision(gate: Gate, class: &CallClass, lifted: bool) -> ToolDecision {
    let cell = match kernel::gated_in(Some(class), lifted) {
        Gated::Known(cell) => {
            let scope = cell.scope.as_str();
            let article = if scope.starts_with(['a', 'e', 'i', 'o', 'u']) {
                "an"
            } else {
                "a"
            };
            format!("{article} {scope} call of class {}", cell.class)
        }
        Gated::Top => "a call of an unknown class".to_owned(),
    };
    match gate {
        Gate::Allow => ToolDecision::Allow,
        Gate::Ask => ToolDecision::RequireApproval {
            reason: format!("the reversibility table asks before {cell}"),
        },
        Gate::Deny => ToolDecision::Deny {
            reason: format!("the reversibility table denies {cell}"),
        },
    }
}

/// The mode that the model-turn activity acts on for a request mode.
///
/// An `Unknown` mode reads as the strictest mode that this binary
/// implements (hub section 2.1). Phase 1 read it as `Shadow`, because it
/// allowed `Shadow` only. Phase 2 allows `Enforce` (issue #3031), so it
/// reads as `Enforce`.
pub(super) const fn acting(mode: RevMode) -> RevMode {
    match mode {
        RevMode::Unknown => RevMode::Enforce,
        RevMode::Off | RevMode::Shadow | RevMode::Enforce => mode,
    }
}

/// The decision that the model-turn activity records for a call of `class`
/// whose app layers decided `app`.
///
/// The table is its own `Strictest` layer after the app policy and the
/// flow rules, so an app `by_name` Allow cannot lower it (R21). Under
/// `Enforce` the stricter answer wins, and on a tie the app decision
/// stays. Under any other mode the app decision stays.
pub fn with_table(
    mode: RevMode,
    app: ToolDecision,
    class: &CallClass,
    modifiers: Modifiers,
) -> ToolDecision {
    match acting(mode) {
        RevMode::Enforce => strictest(
            app,
            table_decision(table_term(class, modifiers), class, modifiers.lifted),
        ),
        RevMode::Off | RevMode::Shadow | RevMode::Unknown => app,
    }
}

/// The decision that the model-turn activity records after the run rules,
/// for a call of `class` whose earlier layers decided `decision`.
///
/// The activity knows one run rule: the speculative rule of a draw or a
/// probe (issue #3008). Under `Enforce` it denies each call of a
/// speculative run that [`speculative`] refuses. A tie keeps `decision`, so
/// a table Deny or an app Deny keeps its own reason. Under any other mode
/// the decision stays, and the workflow counts the would-be refusal.
pub fn with_run_rules(
    mode: RevMode,
    decision: ToolDecision,
    class: &CallClass,
    speculative_run: bool,
) -> ToolDecision {
    match acting(mode) {
        RevMode::Enforce if speculative(speculative_run, class) => strictest(
            decision,
            ToolDecision::Deny {
                reason: SPECULATIVE.to_owned(),
            },
        ),
        RevMode::Off | RevMode::Shadow | RevMode::Enforce | RevMode::Unknown => decision,
    }
}

/// Whether the speculative rule refuses a call of `class` in a run that is
/// speculative when `speculative_run` holds (V10, issue #3008).
///
/// A draw or a probe dispatches only a `HarnessVerified` `Clean` call at or
/// below `Internal`, whose change the harness discards. An app tool records
/// `Declared`, so the rule refuses it, a workspace tool that declares
/// `Clean` included.
#[must_use]
pub const fn speculative(speculative_run: bool, class: &CallClass) -> bool {
    kernel::speculative_refuses(
        speculative_run,
        class.scope,
        class.class,
        kernel::verified(&class.basis),
    )
}

/// The gate of an app decision.
const fn gate_of(decision: &ToolDecision) -> Gate {
    match decision {
        ToolDecision::Allow => Gate::Allow,
        ToolDecision::RequireApproval { .. } => Gate::Ask,
        ToolDecision::Deny { .. } => Gate::Deny,
    }
}

/// Read the recorded turn of a run, count it into `rev`, and return the
/// decisions under `Enforce`.
///
/// `workflow` holds one [`Own`] entry for each call. The activity skips the
/// table for a tool that the workflow runs, and does not know a demotion.
/// So the workflow gates those calls.
///
/// - An `Off` run reads nothing and returns `None`.
/// - Each call with a class counts in `calls`, and in `attended_calls`
///   when `attended` holds.
/// - A recorded waiver index lowers the cell of its call, except for a call
///   that the workflow runs itself (issue #3001).
/// - A call counts in `would_ask` or `would_deny` when the table term is
///   stricter than the app layers. Under `Shadow` the record is the app
///   decision. Under `Enforce` the record holds the table decision only
///   when the table was stricter.
/// - A turn with calls and no classes counts in `unclassified_turns`.
///   Under `Enforce` each of its calls that the workflow does not run
///   itself is denied with [`UNCLASSIFIED`].
/// - A demoted tool gates at the top cell, and no waiver lowers it (issue
///   #3005). The run rules and the unclassified Deny read the class
///   before the demotion, so a demotion only raises a gate.
/// - `rules` holds the facts of the run rules. With a read-only mandate the
///   receiver rule refuses each `Internal` call that is not Local (issue
///   #3007). Under `Enforce` such a call is denied with
///   [`RECEIVER_READ_ONLY`], so no waiver, no `attended` and no app Allow
///   lowers it. Under `Shadow` it counts in `receiver_refusals`.
/// - In a draw or a probe the speculative rule refuses each call that the
///   harness does not discard (issue #3008). Under `Enforce` such a call is
///   denied with [`SPECULATIVE`]. The activity denies it too, so the
///   recorded Deny of the rule is no app Deny. Under `Shadow` it counts in
///   `speculative_refusals`.
/// - A call adds to one load count at most. A table Deny wins, then the
///   speculative rule, then the receiver rule, then a table Ask. An app
///   Deny adds no load.
/// - Under `Enforce` the result holds one decision for each call. Under
///   `Shadow` it is `None`, so the recorded decisions stand.
///
/// # Panics
///
/// Panics when a recorded class holds a value outside the vocab of the run.
/// The engine contains the panic and dispatches the task again, so a newer
/// worker can run it (hub M7). An activity never records such a value.
pub fn read_turn(
    run: RevRun,
    turn: &ModelTurn,
    workflow: &[Own],
    attended: bool,
    rules: RunRules,
    rev: &mut RevCounters,
) -> Option<Vec<ToolDecision>> {
    if !run.is_on() {
        return None;
    }
    let enforce = run.mode == RevMode::Enforce;
    let classified = turn.classes.len() == workflow.len();
    if !classified && !workflow.is_empty() {
        rev.unclassified_turns = rev.unclassified_turns.saturating_add(1);
    }
    let mut decisions = Vec::with_capacity(workflow.len());
    for (at, own) in workflow.iter().enumerate() {
        let recorded = turn
            .decisions
            .get(at)
            .cloned()
            .unwrap_or_else(|| ToolDecision::Deny {
                reason: NO_DECISION.to_owned(),
            });
        // A recorded class must be known, also where the workflow reads
        // another class, such as a demoted tool (issue #3005).
        if classified
            && let Some(recorded) = turn.classes.get(at)
            && !known(recorded, run.vocab)
        {
            unknown_class();
        }
        let Some(read) = Read::at(turn, own, classified, at) else {
            decisions.push(ToolDecision::Deny {
                reason: UNCLASSIFIED.to_owned(),
            });
            continue;
        };
        // `calls` keys on the class before a demotion (hub 1.3). The gate
        // reads the demoted class.
        rev.add_call(Some(read.base), attended);
        let class = read.gated();
        let lifted = run.acts();
        let term = table_term(
            class,
            modifiers_at(turn, own.gates(), at, (attended, lifted)),
        );
        let added = if enforce && !own.gates() {
            term != Gate::Allow && recorded == table_decision(term, class, lifted)
        } else {
            term.rank() > gate_of(&recorded).rank()
        };
        let refusal = Refusal::of(rules, &read, lifted);
        // Under `Enforce` the activity denies a call of a speculative run
        // itself. That Deny is term 3, not an app Deny.
        let denied = gate_of(&recorded) == Gate::Deny && recorded != speculative_deny();
        if added && term == Gate::Deny {
            rev.add_load(term, kernel::gated_in(Some(class), lifted));
        } else if refusal.speculative && !denied {
            rev.speculative_refusals = rev.speculative_refusals.saturating_add(1);
        } else if refusal.receiver && !denied {
            rev.receiver_refusals = rev.receiver_refusals.saturating_add(1);
        } else if added {
            rev.add_load(term, kernel::gated_in(Some(class), lifted));
        }
        let decision = if own.gates() {
            strictest(recorded, table_decision(term, class, lifted))
        } else {
            recorded
        };
        decisions.push(refusal.apply(decision));
    }
    enforce.then_some(decisions)
}

/// The `Enforce` Deny of the speculative rule.
fn speculative_deny() -> ToolDecision {
    ToolDecision::Deny {
        reason: SPECULATIVE.to_owned(),
    }
}

/// The answers of the run rules for one call: term 3 of the final rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Refusal {
    /// The speculative rule refused the call (issue #3008).
    speculative: bool,
    /// The receiver rule refused the call (issue #3007).
    receiver: bool,
}

impl Refusal {
    /// The answers of `rules` for the call that `read` names.
    ///
    /// - The speculative rule reads the gated class, so a demoted tool
    ///   loses its `HarnessVerified` basis.
    /// - The receiver rule reads the recorded scope before the `ReadOnly`
    ///   fold, which would refuse every app read. It also reads the scope
    ///   before the demotion, which would refuse nothing.
    /// - The receiver rule reads the role of the gated class. A demoted tool
    ///   is P, so the rule refuses it when its own scope is `Internal`.
    ///   `lifted` holds in a run where phase 3 acts (issue
    ///   #3052).
    fn of(rules: RunRules, read: &Read<'_>, lifted: bool) -> Self {
        let gated = read.gated();
        Self {
            speculative: speculative(rules.speculative, gated),
            receiver: kernel::receiver_refuses(
                rules.read_only_mandate,
                read.base.scope,
                kernel::role_in(Some(gated), lifted),
            ),
        }
    }

    /// The reason of the first rule that refused the call: the speculative
    /// rule, then the receiver rule.
    const fn reason(self) -> Option<&'static str> {
        if self.speculative {
            Some(SPECULATIVE)
        } else if self.receiver {
            Some(RECEIVER_READ_ONLY)
        } else {
            None
        }
    }

    /// Whether a run rule refused the call.
    const fn any(self) -> bool {
        self.speculative || self.receiver
    }

    /// `decision` after the `Enforce` Deny of each rule that refused the
    /// call. A tie keeps the earlier Deny and its reason.
    fn apply(self, decision: ToolDecision) -> ToolDecision {
        let decision = if self.speculative {
            strictest(decision, speculative_deny())
        } else {
            decision
        };
        if self.receiver {
            strictest(
                decision,
                ToolDecision::Deny {
                    reason: RECEIVER_READ_ONLY.to_owned(),
                },
            )
        } else {
            decision
        }
    }
}

/// The reason of the first run rule that refuses a call of class `class`
/// in a run with `rules`, or `None` (issues #3007 and #3008).
///
/// `demoted` holds for a call of a demoted tool. Its rules then read as
/// [`read_turn`] reads them. `lifted` holds in a run that passed the phase
/// 3 patch (issue #3052).
#[must_use]
pub fn run_rule(
    rules: RunRules,
    class: &CallClass,
    (demoted, lifted): (bool, bool),
) -> Option<&'static str> {
    let read = Read {
        base: class,
        demoted: demoted.then(|| demoted_class(Some(class))),
    };
    Refusal::of(rules, &read, lifted).reason()
}

/// What the workflow knows of one call beyond the record of the turn.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Own {
    /// The class of a tool that the workflow runs itself. `None` for any
    /// other call.
    pub class: Option<CallClass>,
    /// The tool is demoted (issue #3005). The gate then reads the call at
    /// [`demoted_class`].
    pub demoted: bool,
}

impl Own {
    /// The workflow gates the call itself: the workflow runs the tool, or
    /// the tool is demoted.
    const fn gates(&self) -> bool {
        self.class.is_some() || self.demoted
    }
}

/// The classes that the gate reads for one call.
struct Read<'a> {
    /// The class before a demotion: the class of a workflow-run tool, else
    /// the recorded class of a classified turn.
    base: &'a CallClass,
    /// The top cell of a demoted tool, or `None`.
    demoted: Option<CallClass>,
}

impl<'a> Read<'a> {
    /// The classes of the call at `at`. `None` for a call with no class
    /// before the demotion: a call of a turn with no classes that the
    /// workflow does not run itself.
    fn at(turn: &'a ModelTurn, own: &'a Own, classified: bool, at: usize) -> Option<Self> {
        let base = own
            .class
            .as_ref()
            .or_else(|| turn.classes.get(at).filter(|_| classified))?;
        Some(Self {
            base,
            demoted: own.demoted.then(|| demoted_class(Some(base))),
        })
    }

    /// The class of the table term and of the bound.
    fn gated(&self) -> &CallClass {
        self.demoted.as_ref().unwrap_or(self.base)
    }
}

/// The table modifiers of the call at `at`.
///
/// The activity matches no waiver for a call that the workflow gates
/// itself, so an index there lowers nothing.
fn modifiers_at(
    turn: &ModelTurn,
    own: bool,
    at: usize,
    (attended, lifted): (bool, bool),
) -> Modifiers {
    let waived = !own && u32::try_from(at).is_ok_and(|index| turn.waived.contains(&index));
    Modifiers {
        waived,
        attended,
        lifted,
    }
}

/// The bound of one call of a recorded turn: what the pivot rule reads
/// (issue #3002).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bound {
    /// The class that the gate read. `None` for a call of a turn with no
    /// classes, whose role is P.
    pub class: Option<CallClass>,
    /// Term 1 of the final rule: the table cell after the modifiers. A
    /// call with no class reads the top cell, which asks.
    pub table: Gate,
    /// Term 3 of the final rule refused the call. That term is the receiver
    /// rule of a run with a read-only mandate (issue #3007). It is also the
    /// speculative rule of a draw or a probe (issue #3008). The pivot rule
    /// then adds no load of its own.
    pub refused: bool,
}

/// The bound of each call of a recorded turn of an opted-in run.
///
/// `workflow`, `attended` and `rules` are the inputs of [`read_turn`],
/// which reads the turn first. So each recorded class is already known to
/// be inside the vocab. An `Off` run reads nothing and gets an empty list.
pub fn bounds(
    run: RevRun,
    turn: &ModelTurn,
    workflow: &[Own],
    attended: bool,
    rules: RunRules,
) -> Vec<Bound> {
    if !run.is_on() {
        return Vec::new();
    }
    let classified = turn.classes.len() == workflow.len();
    workflow
        .iter()
        .enumerate()
        .map(|(at, own)| {
            let read = Read::at(turn, own, classified, at);
            let lifted = run.acts();
            let table = read.as_ref().map_or(Gate::Ask, |read| {
                table_term(
                    read.gated(),
                    modifiers_at(turn, own.gates(), at, (attended, lifted)),
                )
            });
            Bound {
                class: read.as_ref().map(|read| read.gated().clone()),
                table,
                refused: read
                    .as_ref()
                    .is_some_and(|read| Refusal::of(rules, read, lifted).any()),
            }
        })
        .collect()
}

/// Fail the workflow task on a recorded class that this binary does not
/// know. See [`read_turn`].
#[cold]
const fn unknown_class() -> ! {
    super::mode::contained_panic(
        "history recorded a call class that this binary does not know; a newer worker must run it",
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use autumn_harvest::time::Timestamp;

    use super::{
        Bound, Modifiers, Own, RunRules, UNCLASSIFIED, bounds, emit_class, read_turn,
        recorded_class, table_decision, table_term, waived, with_table,
    };
    use crate::message::{ContentPart, StopReason, TokenUsage};
    use crate::policy::ToolDecision;
    use crate::reversibility::kernel::{Gate, stricter};
    use crate::reversibility::{
        Basis, CallClass, CellCounts, RevCounters, RevMode, RevRun, Reversibility, WorkflowRun,
        workflow_run::Case,
    };
    use crate::reversibility::{Waiver, WaiverSource, mcp_key, native_key};
    use crate::tool::ToolEffect;
    use crate::types::ModelTurn;

    /// The live key of the compiled-in tool `email`.
    const EMAIL: &str = "native:email";

    const SHADOW: RevRun = RevRun {
        mode: RevMode::Shadow,
        vocab: 1,
        unknown_outcome: false,
        compensation: false,
    };

    const ENFORCE: RevRun = RevRun {
        mode: RevMode::Enforce,
        vocab: 1,
        unknown_outcome: false,
        compensation: false,
    };

    /// The table of section 1.4 of the hub, as data. Rows are the known
    /// classes and columns are the scopes. An n/a cell holds the answer of
    /// the `Internal` column, where the gate folds it.
    const HUB_TABLE: [[Gate; 4]; 3] = [
        [Gate::Allow, Gate::Allow, Gate::Allow, Gate::Ask],
        [Gate::Allow, Gate::Allow, Gate::Ask, Gate::Ask],
        [Gate::Ask, Gate::Ask, Gate::Ask, Gate::Ask],
    ];

    fn column(scope: ToolEffect) -> usize {
        ToolEffect::ALL
            .iter()
            .position(|each| *each == scope)
            .unwrap_or_default()
    }

    fn row(class: Reversibility) -> usize {
        Reversibility::KNOWN
            .iter()
            .position(|each| *each == class)
            .unwrap_or_default()
    }

    /// The app decision of a gate, with a reason that no table writes.
    fn app(gate: Gate) -> ToolDecision {
        match gate {
            Gate::Allow => ToolDecision::Allow,
            Gate::Ask => ToolDecision::RequireApproval {
                reason: "the app asks".to_owned(),
            },
            Gate::Deny => ToolDecision::Deny {
                reason: "the app denies".to_owned(),
            },
        }
    }

    fn gate_of(decision: &ToolDecision) -> Gate {
        match decision {
            ToolDecision::Allow => Gate::Allow,
            ToolDecision::RequireApproval { .. } => Gate::Ask,
            ToolDecision::Deny { .. } => Gate::Deny,
        }
    }

    /// The workflow entries of calls with these workflow-run classes and no
    /// demotion.
    pub(super) fn own(classes: &[Option<CallClass>]) -> Vec<Own> {
        classes
            .iter()
            .map(|class| Own {
                class: class.clone(),
                demoted: false,
            })
            .collect()
    }

    /// A turn of `n` calls with these decisions and classes.
    fn turn(decisions: Vec<ToolDecision>, classes: Vec<CallClass>) -> ModelTurn {
        let content = (0..decisions.len())
            .map(|at| ContentPart::ToolCall {
                id: format!("c{at}"),
                name: format!("tool{at}"),
                arguments: json!({}),
            })
            .collect();
        ModelTurn {
            decisions,
            classes,
            ..ModelTurn::reply(content, StopReason::ToolUse, TokenUsage::default())
        }
    }

    /// Counts that hold one call at the gate cell named `key`.
    fn cells(key: &str) -> CellCounts {
        serde_json::from_value(json!({ key: 1 })).unwrap_or_default()
    }

    /// The counter key of the gate cell of `(scope, class)`, folded as the
    /// gate folds it.
    fn cell_key(scope: ToolEffect, class: Reversibility) -> String {
        let scope = match (scope, class) {
            (ToolEffect::ReadOnly, Reversibility::Clean) => "read_only",
            (ToolEffect::ReadOnly | ToolEffect::Internal, _) => "internal",
            (ToolEffect::Write, _) => "write",
            (ToolEffect::External, _) => "external",
        };
        format!("{scope}_{}", class.as_str())
    }

    /// The decision that the Shadow activity and the Enforce activity
    /// record for each app answer at each of the twelve cells. Under
    /// Shadow the decision stays the app answer. Under Enforce the table is
    /// a layer that no app answer lowers. The workflow counts the same
    /// would-be load from either record.
    #[test]
    fn all_twelve_cells_and_each_layering_under_shadow_and_enforce() {
        for scope in ToolEffect::ALL {
            for class in Reversibility::KNOWN {
                for basis in [Basis::HarnessVerified, Basis::Declared] {
                    let verified = basis == Basis::HarnessVerified;
                    let call = CallClass::new(scope, class, basis);
                    let bound = if verified {
                        class
                    } else {
                        Reversibility::Irreversible
                    };
                    let table = HUB_TABLE[row(bound)][column(scope)];
                    assert_eq!(table_term(&call, Modifiers::default()), table, "{call:?}");
                    for gate in Gate::ALL {
                        let shadow =
                            with_table(RevMode::Shadow, app(gate), &call, Modifiers::default());
                        assert_eq!(shadow, app(gate), "{call:?} {gate:?}");
                        let unknown =
                            with_table(RevMode::Unknown, app(gate), &call, Modifiers::default());
                        let enforce =
                            with_table(RevMode::Enforce, app(gate), &call, Modifiers::default());
                        assert_eq!(unknown, enforce, "a phase 2 activity reads it as Enforce");
                        assert_eq!(
                            gate_of(&enforce),
                            stricter(gate, table),
                            "{call:?} {gate:?}"
                        );
                        let want = if table.rank() > gate.rank() {
                            table_decision(table, &call, false)
                        } else {
                            app(gate)
                        };
                        assert_eq!(enforce, want, "{call:?} {gate:?}");

                        let added = table.rank() > gate.rank();
                        let ask = if added && table == Gate::Ask {
                            cells(&cell_key(scope, bound))
                        } else {
                            CellCounts::default()
                        };
                        for (run, recorded) in [(SHADOW, shadow), (ENFORCE, enforce)] {
                            let mut rev = RevCounters::default();
                            let recorded_turn = turn(vec![recorded.clone()], vec![call.clone()]);
                            let out = read_turn(
                                run,
                                &recorded_turn,
                                &own(&[None]),
                                false,
                                RunRules::default(),
                                &mut rev,
                            );
                            let kept = (run.mode == RevMode::Enforce).then(|| vec![recorded]);
                            assert_eq!(out, kept, "{call:?} {gate:?} {run:?}");
                            assert_eq!(rev.would_ask, ask, "{call:?} {gate:?} {run:?}");
                            assert!(rev.would_deny.is_empty(), "no table term denies");
                            assert!(!rev.calls.is_empty(), "the call counts");
                        }
                    }
                }
            }
        }
    }

    /// Record row 1 and R21. An app `by_name` Allow does not lower a table
    /// Ask. Under Shadow the call still runs, and the would-be Ask counts.
    #[test]
    fn an_app_by_name_allow_does_not_lower_a_table_ask() {
        let call = CallClass::new(ToolEffect::External, Reversibility::Clean, Basis::Declared);
        let enforce = with_table(
            RevMode::Enforce,
            ToolDecision::Allow,
            &call,
            Modifiers::default(),
        );
        assert!(
            matches!(&enforce, ToolDecision::RequireApproval { reason } if reason.contains("reversibility")),
            "{enforce:?}"
        );
        let shadow = with_table(
            RevMode::Shadow,
            ToolDecision::Allow,
            &call,
            Modifiers::default(),
        );
        assert_eq!(shadow, ToolDecision::Allow);
        let mut rev = RevCounters::default();
        let recorded = turn(vec![shadow], vec![call]);
        assert_eq!(
            read_turn(
                SHADOW,
                &recorded,
                &own(&[None]),
                false,
                RunRules::default(),
                &mut rev
            ),
            None
        );
        assert_eq!(rev.would_ask, cells("external_irreversible"));
    }

    /// The activity skips the table for a call that the workflow runs
    /// itself. The workflow gates it by its own class.
    #[test]
    fn the_workflow_gates_a_workflow_run_call_by_its_own_class() {
        let stand_in = CallClass::new(
            ToolEffect::Internal,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let case = |mode| Case {
            mode,
            read_only_mandate: false,
            draw_effects: None,
        };
        let durable = WorkflowRun::DurableDelegate.class(case(RevMode::Shadow));
        let inline = WorkflowRun::InlineDelegate.class(case(RevMode::Shadow));
        let recorded = turn(
            vec![ToolDecision::Allow, ToolDecision::Allow],
            vec![stand_in.clone(), stand_in],
        );
        let workflow = [Some(durable.clone()), Some(inline)];

        let mut rev = RevCounters::default();
        assert_eq!(
            read_turn(
                SHADOW,
                &recorded,
                &own(&workflow),
                false,
                RunRules::default(),
                &mut rev
            ),
            None
        );
        assert_eq!(rev.would_ask, cells("internal_irreversible"));
        let calls: serde_json::Value = serde_json::to_value(rev.calls).unwrap_or_default();
        assert_eq!(
            calls,
            json!({
                "harness_verified": {"internal_clean": 1},
                "declared": {"internal_irreversible": 1},
            }),
            "each call counts at its workflow class"
        );

        let mut rev = RevCounters::default();
        let out = read_turn(
            ENFORCE,
            &recorded,
            &own(&workflow),
            false,
            RunRules::default(),
            &mut rev,
        );
        assert_eq!(
            out,
            Some(vec![
                table_decision(Gate::Ask, &durable, false),
                ToolDecision::Allow
            ])
        );
        assert_eq!(rev.would_ask, cells("internal_irreversible"));

        // The activity matches no waiver for a workflow-run call, so a
        // recorded index there lowers nothing (issue #3001).
        let mut waived = recorded;
        waived.waived = vec![0];
        let mut rev = RevCounters::default();
        let out = read_turn(
            ENFORCE,
            &waived,
            &own(&workflow),
            false,
            RunRules::default(),
            &mut rev,
        );
        assert_eq!(
            out.and_then(|decisions| decisions.into_iter().next()),
            Some(table_decision(Gate::Ask, &durable, false))
        );
        assert_eq!(rev.would_ask, cells("internal_irreversible"));
    }

    /// Hub 1.3, "Cells". A demoted call gates at the top cell, but `calls`
    /// keys on its declared class. So the counters keep its recorded scope
    /// and basis (issue #3005).
    #[test]
    fn a_demoted_call_counts_at_its_recorded_class() {
        let recorded_class = CallClass::new(
            ToolEffect::Internal,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let recorded = turn(vec![ToolDecision::Allow], vec![recorded_class]);
        let demoted = [Own {
            class: None,
            demoted: true,
        }];

        let mut rev = RevCounters::default();
        let _ = read_turn(
            SHADOW,
            &recorded,
            &demoted,
            false,
            RunRules::default(),
            &mut rev,
        );
        let calls: serde_json::Value = serde_json::to_value(rev.calls).unwrap_or_default();
        assert_eq!(
            calls,
            json!({"harness_verified": {"internal_clean": 1}}),
            "the call counts at its recorded scope and basis, not at the top cell"
        );
        assert_eq!(
            rev.would_ask,
            cells("external_irreversible"),
            "the gate still reads the top cell"
        );
    }

    /// Issue #3030. The table reason names the gated cell with the article
    /// of its scope. An app read is no trusted source, so it gates as an
    /// `Internal` call.
    #[test]
    fn the_table_reason_takes_the_article_of_the_scope() {
        let reason = |scope, gate| {
            let class = CallClass::new(scope, Reversibility::Irreversible, Basis::Declared);
            match table_decision(gate, &class, false) {
                ToolDecision::RequireApproval { reason } | ToolDecision::Deny { reason } => reason,
                ToolDecision::Allow => String::new(),
            }
        };
        let ask = "the reversibility table asks before";
        assert_eq!(
            reason(ToolEffect::ReadOnly, Gate::Ask),
            format!("{ask} an internal call of class irreversible")
        );
        assert_eq!(
            reason(ToolEffect::Write, Gate::Ask),
            format!("{ask} a write call of class irreversible")
        );
        assert_eq!(
            reason(ToolEffect::External, Gate::Deny),
            "the reversibility table denies an external call of class irreversible"
        );
    }

    /// Record row 8, `Shadow` half. A turn with no classes counts as
    /// unclassified and keeps its decisions. Under `Enforce` each call that
    /// the workflow does not run itself is denied. The run of the row is
    /// `unclassified` in `tests/agent_reversibility.rs` (issue #3030).
    #[test]
    fn a_turn_with_no_classes_counts_as_unclassified() {
        let inline = WorkflowRun::InlineDelegate.class(Case {
            mode: RevMode::Enforce,
            read_only_mandate: false,
            draw_effects: None,
        });
        let recorded = turn(vec![ToolDecision::Allow, ToolDecision::Allow], Vec::new());
        let workflow = [Some(inline), None];

        let mut rev = RevCounters::default();
        assert_eq!(
            read_turn(
                SHADOW,
                &recorded,
                &own(&workflow),
                false,
                RunRules::default(),
                &mut rev
            ),
            None
        );
        assert_eq!(rev.unclassified_turns, 1);
        assert!(rev.would_ask.is_empty());

        let mut rev = RevCounters::default();
        let out = read_turn(
            ENFORCE,
            &recorded,
            &own(&workflow),
            false,
            RunRules::default(),
            &mut rev,
        );
        assert_eq!(
            out,
            Some(vec![
                ToolDecision::Allow,
                ToolDecision::Deny {
                    reason: UNCLASSIFIED.to_owned()
                },
            ])
        );
        assert!(UNCLASSIFIED.contains("call the tool again"));
        assert_eq!(rev.unclassified_turns, 1);

        // A turn with no calls has no classes and is not unclassified.
        let mut rev = RevCounters::default();
        let empty = turn(Vec::new(), Vec::new());
        assert_eq!(
            read_turn(SHADOW, &empty, &[], false, RunRules::default(), &mut rev),
            None
        );
        assert!(rev.is_empty());
    }

    /// Issue #3002. The bound of each call is the class that the gate read
    /// and its table term. A workflow-run call takes its own class and no
    /// waiver. A call of a turn with no classes has no class, and its
    /// table term asks. An `Off` run reads no bound.
    #[test]
    fn each_call_has_the_bound_that_the_gate_read() {
        let email = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let inline = WorkflowRun::InlineDelegate.class(Case {
            mode: RevMode::Shadow,
            read_only_mandate: false,
            draw_effects: None,
        });
        let mut recorded = turn(
            vec![ToolDecision::Allow, ToolDecision::Allow],
            vec![email.clone(), email.clone()],
        );
        recorded.waived = vec![0, 1];
        let workflow = [None, Some(inline.clone())];
        assert_eq!(
            bounds(
                SHADOW,
                &recorded,
                &own(&workflow),
                false,
                RunRules::default()
            ),
            vec![
                Bound {
                    class: Some(email),
                    table: Gate::Allow,
                    refused: false,
                },
                Bound {
                    class: Some(inline),
                    table: Gate::Allow,
                    refused: false,
                },
            ]
        );
        recorded.classes.clear();
        assert_eq!(
            bounds(
                SHADOW,
                &recorded,
                &own(&[None, None]),
                false,
                RunRules::default()
            ),
            vec![
                Bound {
                    class: None,
                    table: Gate::Ask,
                    refused: false,
                };
                2
            ]
        );
        assert_eq!(
            bounds(
                RevRun::OFF,
                &recorded,
                &own(&[None, None]),
                false,
                RunRules::default()
            ),
            []
        );
    }

    /// A run with no opt-in reads nothing and counts nothing.
    #[test]
    fn an_off_run_reads_nothing() {
        let mut rev = RevCounters::default();
        let recorded = turn(vec![ToolDecision::Allow], Vec::new());
        assert_eq!(
            read_turn(
                RevRun::OFF,
                &recorded,
                &own(&[None]),
                false,
                RunRules::default(),
                &mut rev
            ),
            None
        );
        assert!(rev.is_empty());
    }

    /// `attended` counts the call in the attended subset, and lowers an
    /// Ask in the `Clean` and `Residue` rows only. A recorded waiver index
    /// lowers its own cell.
    #[test]
    fn the_workflow_reads_the_modifiers_that_the_turn_recorded() {
        let clean = CallClass::new(
            ToolEffect::External,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let wide = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let mut recorded = turn(
            vec![ToolDecision::Allow, ToolDecision::Allow],
            vec![clean, wide],
        );
        let mut rev = RevCounters::default();
        read_turn(
            SHADOW,
            &recorded,
            &own(&[None, None]),
            true,
            RunRules::default(),
            &mut rev,
        );
        assert_eq!(rev.would_ask, cells("external_irreversible"));
        assert_eq!(rev.attended_calls, rev.calls);

        recorded.waived = vec![1];
        let mut rev = RevCounters::default();
        read_turn(
            SHADOW,
            &recorded,
            &own(&[None, None]),
            true,
            RunRules::default(),
            &mut rev,
        );
        assert!(rev.would_ask.is_empty(), "{rev:?}");
    }

    /// A native waiver on `(tool, scope, class)` for each source, with no
    /// expiry.
    fn native(tool: &str, scope: ToolEffect, class: Reversibility) -> Waiver {
        Waiver::Native {
            tool: tool.to_owned(),
            scope,
            class,
            sources: WaiverSource::KNOWN.into_iter().collect(),
            expires_at: None,
        }
    }

    fn at(text: &str) -> Timestamp {
        text.parse().unwrap_or_default()
    }

    /// Record row 2 (issue #3001), with constructed `HarnessVerified`
    /// classes. `attended` lowers `(Write, Residue)` and leaves
    /// `(Write, Irreversible)` at Ask. A live waiver lowers only its own
    /// cell. An operator Deny stays Deny when the call is attended and
    /// waived.
    #[test]
    fn attended_and_a_waiver_lower_only_the_cells_of_the_hub_table() {
        let now = at("2027-01-01T00:00:00Z");
        let residue = CallClass::new(
            ToolEffect::Write,
            Reversibility::Residue,
            Basis::HarnessVerified,
        );
        let irreversible = CallClass::new(
            ToolEffect::Write,
            Reversibility::Irreversible,
            Basis::HarnessVerified,
        );
        let none: [Waiver; 0] = [];
        // The waiver of `save` on `class`, read with no lift.
        let save = |class: &CallClass, registered: bool, list: &[Waiver], person: bool| {
            let key = registered.then(|| native_key("save"));
            waived(key.as_deref(), class, list, (person, false), now)
        };
        let unattended = Modifiers::default();
        let attended = Modifiers {
            waived: false,
            attended: true,
            lifted: false,
        };

        // Attended `(Write, Residue)` is Allow, unattended is Ask.
        assert_eq!(table_term(&residue, unattended), Gate::Ask);
        assert_eq!(table_term(&residue, attended), Gate::Allow);
        assert!(!save(&residue, true, &none, true));
        // Attended `(Write, Irreversible)` stays Ask.
        assert_eq!(table_term(&irreversible, attended), Gate::Ask);
        let enforce = with_table(
            RevMode::Enforce,
            ToolDecision::Allow,
            &irreversible,
            attended,
        );
        assert_eq!(enforce, table_decision(Gate::Ask, &irreversible, false));

        // A waiver on the exact gated cell lowers it, attended or not.
        let own = [native(
            "save",
            ToolEffect::Write,
            Reversibility::Irreversible,
        )];
        for person in [false, true] {
            assert!(save(&irreversible, true, &own, person));
        }
        let lowered = Modifiers {
            waived: true,
            attended: true,
            lifted: false,
        };
        assert_eq!(table_term(&irreversible, lowered), Gate::Allow);
        assert_eq!(
            with_table(
                RevMode::Enforce,
                ToolDecision::Allow,
                &irreversible,
                lowered
            ),
            ToolDecision::Allow
        );
        // Attended already lowers the `Residue` cell, so a waiver there
        // lowers nothing more, and the turn records no index for it.
        let residue_waiver = [native("save", ToolEffect::Write, Reversibility::Residue)];
        assert!(!save(&residue, true, &residue_waiver, true));
        assert!(save(&residue, true, &residue_waiver, false));

        // A waiver on another cell, another tool or an unregistered tool
        // lowers nothing.
        let other = [
            native("save", ToolEffect::Write, Reversibility::Residue),
            native("save", ToolEffect::External, Reversibility::Irreversible),
            native("send", ToolEffect::Write, Reversibility::Irreversible),
        ];
        assert!(!save(&irreversible, true, &other, false));
        assert!(!save(&irreversible, false, &own, false));

        // An operator Deny stays Deny when attended and waived.
        let gated = crate::reversibility::kernel::gated_class(Some(&irreversible));
        let denied = crate::reversibility::kernel::cell_gate(gated, false, false, true);
        assert_eq!(denied, Gate::Deny);
        let operator = ToolDecision::Deny {
            reason: "the operator denies".to_owned(),
        };
        assert_eq!(
            with_table(RevMode::Enforce, operator.clone(), &irreversible, lowered),
            operator
        );
        assert_eq!(
            with_table(RevMode::Shadow, operator.clone(), &irreversible, lowered),
            operator
        );
    }

    /// Hub 1.4. A waiver is live only before its expiry, on the clock of
    /// the activity. A waiver on an `Unknown` class, an unknown kind and a
    /// call whose class is `Unknown` match nothing. A top-cell waiver does
    /// not lower an unknown tool.
    #[test]
    fn an_expired_or_unknown_waiver_lowers_nothing() {
        let call = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let mut expiring = native("email", ToolEffect::External, Reversibility::Irreversible);
        if let Waiver::Native { expires_at, .. } = &mut expiring {
            *expires_at = Some(at("2027-01-01T00:00:00Z"));
        }
        let waivers = [expiring];
        assert!(waived(
            Some(EMAIL),
            &call,
            &waivers,
            (false, false),
            at("2026-12-31T23:59:59Z")
        ));
        assert!(!waived(
            Some(EMAIL),
            &call,
            &waivers,
            (false, false),
            at("2027-01-01T00:00:00Z")
        ));
        assert!(!waived(
            Some(EMAIL),
            &call,
            &waivers,
            (false, false),
            at("2027-06-01T00:00:00Z")
        ));

        let now = at("2027-01-01T00:00:00Z");
        let unknown = [
            native("email", ToolEffect::External, Reversibility::Unknown),
            Waiver::Unknown,
        ];
        assert!(!waived(Some(EMAIL), &call, &unknown, (false, false), now));
        let top = [native(
            "email",
            ToolEffect::External,
            Reversibility::Irreversible,
        )];
        let mut odd = call.clone();
        odd.class = Reversibility::Unknown;
        assert!(!waived(Some(EMAIL), &odd, &top, (false, false), now));
        assert!(!waived(None, &call, &top, (false, false), now));
        let mcp = [Waiver::Mcp {
            server: "mail".to_owned(),
            tool: "email".to_owned(),
            entry_digest: "sha256:00".to_owned(),
            scope: ToolEffect::External,
            class: Reversibility::Irreversible,
            sources: WaiverSource::KNOWN.into_iter().collect(),
            expires_at: None,
        }];
        assert!(
            !waived(Some(EMAIL), &call, &mcp, (false, false), now),
            "no native tool matches an mcp waiver"
        );
        assert_eq!(native_key("email"), EMAIL);

        // Issue #3058. An mcp waiver matches only the exact live entry
        // digest of its pair. A native waiver never matches an imported key.
        let live = mcp_key("mail", "email", "sha256:00");
        assert!(waived(Some(&live), &call, &mcp, (false, false), now));
        let drifted = mcp_key("mail", "email", "sha256:01");
        assert!(!waived(Some(&drifted), &call, &mcp, (false, false), now));
        assert!(!waived(Some(&live), &call, &top, (false, false), now));
    }

    /// Hub M7. A recorded class outside the vocab of the run fails the
    /// workflow task. It never reads as a known class.
    #[test]
    #[should_panic(expected = "does not know")]
    fn an_unknown_recorded_class_fails_the_task() {
        let unknown = CallClass::new(ToolEffect::Write, Reversibility::Unknown, Basis::Declared);
        let recorded = turn(vec![ToolDecision::Allow], vec![unknown]);
        read_turn(
            SHADOW,
            &recorded,
            &own(&[None]),
            false,
            RunRules::default(),
            &mut RevCounters::default(),
        );
    }

    /// Hub M7, for a basis that this binary does not know.
    #[test]
    #[should_panic(expected = "does not know")]
    fn an_unknown_recorded_basis_fails_the_task() {
        let unknown = CallClass::new(
            ToolEffect::Write,
            Reversibility::Irreversible,
            Basis::Unknown,
        );
        let recorded = turn(vec![ToolDecision::Allow], vec![unknown]);
        read_turn(
            SHADOW,
            &recorded,
            &own(&[None]),
            false,
            RunRules::default(),
            &mut RevCounters::default(),
        );
    }

    /// The recorder clamps the declared class, keeps the declaration and
    /// emits each value inside the vocab.
    #[test]
    fn a_recorded_class_keeps_the_declaration_and_the_clamp() {
        use std::sync::Arc;

        use crate::skill::SkillTool;
        use crate::tool::{FnTool, Tool};

        let app: Arc<dyn Tool> = Arc::new(
            FnTool::new("lookup", "t", json!({}), |_| async { Ok(json!(null)) })
                .effect(ToolEffect::ReadOnly)
                .reversibility(Reversibility::Clean),
        );
        let class = recorded_class(Some(app.as_ref()), 1);
        assert_eq!(class.scope, ToolEffect::ReadOnly);
        assert_eq!(class.class, Reversibility::Irreversible);
        assert_eq!(class.declared, Some(Reversibility::Clean));
        assert_eq!(class.basis, Basis::Declared);

        let skill: Arc<dyn Tool> = Arc::new(SkillTool);
        let class = recorded_class(Some(skill.as_ref()), 1);
        assert_eq!(class.class, Reversibility::Clean);
        assert_eq!(class.declared, None);
        assert_eq!(class.basis, Basis::HarnessVerified);
        let narrow = recorded_class(Some(skill.as_ref()), 0);
        assert_eq!(narrow.class, Reversibility::Irreversible);
        assert_eq!(narrow.declared, None, "the declaration equals the bound");

        let unknown = recorded_class(None, 1);
        assert_eq!(
            unknown,
            CallClass::new(
                ToolEffect::External,
                Reversibility::Irreversible,
                Basis::Declared
            )
        );

        let mut odd = CallClass::new(ToolEffect::Write, Reversibility::Unknown, Basis::Unknown);
        odd.declared = Some(Reversibility::Unknown);
        let emitted = emit_class(odd, 1);
        assert_eq!(emitted.class, Reversibility::Irreversible);
        assert_eq!(emitted.basis, Basis::Declared);
        assert_eq!(emitted.declared, None);
    }
}

#[cfg(test)]
mod speculative_tests {
    use serde_json::json;

    use super::tests::own;
    use super::{RECEIVER_READ_ONLY, RunRules, SPECULATIVE, bounds, read_turn, with_run_rules};
    use crate::message::{ContentPart, StopReason, TokenUsage};
    use crate::policy::ToolDecision;
    use crate::reversibility::{
        Basis, CallClass, RevCounters, RevMode, RevRun, Reversibility, WorkflowRun,
        workflow_run::Case,
    };
    use crate::tool::ToolEffect;
    use crate::types::ModelTurn;

    const SHADOW: RevRun = RevRun {
        mode: RevMode::Shadow,
        vocab: 1,
        unknown_outcome: false,
        compensation: false,
    };

    const ENFORCE: RevRun = RevRun {
        mode: RevMode::Enforce,
        vocab: 1,
        unknown_outcome: false,
        compensation: false,
    };

    const DRAW: RunRules = RunRules {
        read_only_mandate: false,
        speculative: true,
    };

    fn turn(decisions: Vec<ToolDecision>, classes: Vec<CallClass>) -> ModelTurn {
        let content = (0..decisions.len())
            .map(|at| ContentPart::ToolCall {
                id: format!("c{at}"),
                name: format!("tool{at}"),
                arguments: json!({}),
            })
            .collect();
        ModelTurn {
            decisions,
            classes,
            ..ModelTurn::reply(content, StopReason::ToolUse, TokenUsage::default())
        }
    }

    fn deny(reason: &str) -> ToolDecision {
        ToolDecision::Deny {
            reason: reason.to_owned(),
        }
    }

    /// The recorded class of an app tool that declares `Clean`.
    fn app(scope: ToolEffect) -> CallClass {
        let mut class = CallClass::new(scope, Reversibility::Irreversible, Basis::Declared);
        class.declared = Some(Reversibility::Clean);
        class
    }

    /// A trusted read: a built-in `ReadOnly` call on the fixed list.
    fn trusted_read() -> CallClass {
        CallClass::new(
            ToolEffect::ReadOnly,
            Reversibility::Clean,
            Basis::HarnessVerified,
        )
    }

    const fn case() -> Case<'static> {
        Case {
            mode: RevMode::Shadow,
            read_only_mandate: false,
            draw_effects: None,
        }
    }

    /// The calls of one draw turn, as the activity sees them. The app write
    /// and the app read each ask at the table. The third app call has an
    /// app Deny. Then a trusted read, an inline delegation and a durable
    /// delegation, which the workflow runs itself.
    fn draw_turn(recorded: [ToolDecision; 3]) -> (ModelTurn, Vec<Option<CallClass>>) {
        let [write, read, denied] = recorded;
        let stand_in = app(ToolEffect::Internal);
        let turn = turn(
            vec![
                write,
                read,
                denied,
                ToolDecision::Allow,
                ToolDecision::Allow,
                ToolDecision::Allow,
            ],
            vec![
                app(ToolEffect::Write),
                app(ToolEffect::ReadOnly),
                app(ToolEffect::Write),
                trusted_read(),
                stand_in.clone(),
                stand_in,
            ],
        );
        let workflow = vec![
            None,
            None,
            None,
            None,
            Some(WorkflowRun::InlineDelegate.class(case())),
            Some(WorkflowRun::DurableDelegate.class(case())),
        ];
        (turn, workflow)
    }

    /// V10 under `Shadow` (issue #3008). Each call that a draw cannot
    /// discard counts once in `speculative_refusals`, and not again as a
    /// would-be Ask of the table. An app Deny adds no load. A trusted read
    /// and an inline delegation pass. The decisions stand.
    #[test]
    fn a_shadow_draw_counts_each_refusal_before_the_table_ask() {
        let (recorded, workflow) = draw_turn([
            ToolDecision::Allow,
            ToolDecision::Allow,
            deny("the app denies"),
        ]);
        let mut rev = RevCounters::default();
        assert_eq!(
            read_turn(SHADOW, &recorded, &own(&workflow), false, DRAW, &mut rev),
            None
        );
        assert_eq!(rev.speculative_refusals, 3, "{rev:?}");
        assert!(rev.would_ask.is_empty(), "{rev:?}");
        assert_eq!(rev.receiver_refusals, 0);

        let refused: Vec<bool> = bounds(SHADOW, &recorded, &own(&workflow), false, DRAW)
            .iter()
            .map(|bound| bound.refused)
            .collect();
        assert_eq!(refused, [true, true, true, false, false, true]);

        // A run that is not speculative counts the same turn at the table.
        let mut rev = RevCounters::default();
        read_turn(
            SHADOW,
            &recorded,
            &own(&workflow),
            false,
            RunRules::default(),
            &mut rev,
        );
        assert_eq!(rev.speculative_refusals, 0);
        assert!(!rev.would_ask.is_empty());
    }

    /// The speculative rule wins over the receiver rule. A call adds one
    /// load count at most.
    #[test]
    fn the_speculative_rule_counts_before_the_receiver_rule() {
        let recorded = turn(vec![ToolDecision::Allow], vec![app(ToolEffect::Internal)]);
        let both = RunRules {
            read_only_mandate: true,
            speculative: true,
        };
        let mut rev = RevCounters::default();
        read_turn(SHADOW, &recorded, &own(&[None]), false, both, &mut rev);
        assert_eq!(rev.speculative_refusals, 1);
        assert_eq!(rev.receiver_refusals, 0);

        let out = read_turn(ENFORCE, &recorded, &own(&[None]), false, both, &mut rev);
        assert_eq!(out, Some(vec![deny(SPECULATIVE)]));
        assert_ne!(SPECULATIVE, RECEIVER_READ_ONLY);
    }

    /// V10 under `Enforce`. The activity denies each app call that a draw
    /// cannot discard, and the workflow denies such a call that it runs
    /// itself. Each refusal counts once, and an app Deny adds no load.
    #[test]
    fn an_enforced_draw_denies_each_call_that_it_cannot_discard() {
        let classes = draw_turn(std::array::from_fn(|_| ToolDecision::Allow))
            .0
            .classes;
        let recorded = [0, 1, 2].map(|at| {
            let app = if at == 2 {
                deny("the app denies")
            } else {
                ToolDecision::Allow
            };
            with_run_rules(RevMode::Enforce, app, &classes[at], true)
        });
        assert_eq!(recorded[0], deny(SPECULATIVE));
        assert_eq!(recorded[1], deny(SPECULATIVE));
        assert_eq!(recorded[2], deny("the app denies"), "a tie keeps the app");
        let (recorded, workflow) = draw_turn(recorded);
        let mut rev = RevCounters::default();
        let out = read_turn(ENFORCE, &recorded, &own(&workflow), false, DRAW, &mut rev);
        assert_eq!(
            out,
            Some(vec![
                deny(SPECULATIVE),
                deny(SPECULATIVE),
                deny("the app denies"),
                ToolDecision::Allow,
                ToolDecision::Allow,
                deny(SPECULATIVE),
            ])
        );
        assert_eq!(rev.speculative_refusals, 3, "{rev:?}");
        assert!(rev.would_ask.is_empty(), "{rev:?}");
    }

    /// The activity layer of the rule acts under `Enforce` only. An
    /// `Unknown` request mode acts as `Enforce` (issue #3031). `Shadow`,
    /// `Off` and a run that is not speculative keep the decision. A
    /// trusted read and a confined call pass.
    #[test]
    fn the_activity_layer_denies_only_under_enforce() {
        let write = app(ToolEffect::Write);
        for mode in [RevMode::Off, RevMode::Shadow] {
            assert_eq!(
                with_run_rules(mode, ToolDecision::Allow, &write, true),
                ToolDecision::Allow
            );
        }
        assert_eq!(
            with_run_rules(RevMode::Enforce, ToolDecision::Allow, &write, false),
            ToolDecision::Allow
        );
        for mode in [RevMode::Enforce, RevMode::Unknown] {
            assert_eq!(
                with_run_rules(mode, ToolDecision::Allow, &write, true),
                deny(SPECULATIVE),
                "{mode:?}"
            );
        }
        let ask = ToolDecision::RequireApproval {
            reason: "the app asks".to_owned(),
        };
        assert_eq!(
            with_run_rules(RevMode::Enforce, ask, &write, true),
            deny(SPECULATIVE)
        );
        let mut confined = CallClass::new(
            ToolEffect::Internal,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        confined.confined = true;
        for class in [trusted_read(), confined] {
            assert_eq!(
                with_run_rules(RevMode::Enforce, ToolDecision::Allow, &class, true),
                ToolDecision::Allow
            );
        }
        assert!(SPECULATIVE.contains("discard"));
    }
}
