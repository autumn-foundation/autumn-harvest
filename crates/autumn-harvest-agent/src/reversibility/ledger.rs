//! The code tokens of the write ledger (issue #3071, phase 5 of #2972).
//!
//! The record lives in core, in [`autumn_harvest::write_ledger`], so each
//! backend stores one shape. Core cannot name the types of this crate. So
//! this module maps each of them to a [`LedgerCode`].
//!
//! - Each code equals the serde wire name of its variant. A test lists every
//!   variant with an exhaustive match, so a new variant fails the build.
//! - Each fixed code is a `static`. The compiler checks it, so no run-time
//!   path panics.
//! - A code of a tool, such as a residue code, is checked at run time. A code
//!   that fails the check maps to `None`, and its kind still records.
//! - A list keeps at most [`MAX_LEDGER_TAGS`] entries, in source order. The
//!   second value of the pair says whether entries were dropped. The caller
//!   sets `truncated` on the entry.
//!
//! The write-path activities stage one entry per resolved step through
//! [`stage_call`] and [`stage_compensation`] (issue #3073). Each reads only
//! the activity input and its result, which `ActivityScheduled` and the
//! completion event record. With the switch off, each returns at once.
//!
//! Two fields stay out on purpose. The `evidence` text of a probed basis
//! has no run-time check, so the class carries the basis kind only (#3069).
//! A waiver records its kind only, because history keeps no more.

use autumn_harvest::ExecutionId;
use autumn_harvest::context::ActivityContext;
use autumn_harvest::ledger_digest::LedgerRoot;
use autumn_harvest::write_ledger::{
    LedgerCallRef, LedgerClass, LedgerCode, LedgerCodes, LedgerId, LedgerStep, LedgerTag,
    LedgerTags, LedgerUnknown, MAX_LEDGER_TAGS, WriteLedgerConfig, WriteLedgerError,
};

use super::class::{Basis, CallClass, Residue, Reversibility};
use super::compensate::{CompensateRequest, Compensated};
use super::effect::Violation;
use super::undo::CompensationStatus;
use super::undo_signal::CallRef;
use super::waiver::Waiver;
use super::wire::{IrreversibleEffect, OutcomeKind, UnknownCause, UnknownOutcome};
use crate::tool::ToolEffect;
use crate::types::{ToolCallRequest, ToolOutcome};

static READ_ONLY: LedgerCode = LedgerCode::from_static("read_only");
static INTERNAL: LedgerCode = LedgerCode::from_static("internal");
static WRITE: LedgerCode = LedgerCode::from_static("write");
static EXTERNAL: LedgerCode = LedgerCode::from_static("external");

static CLEAN: LedgerCode = LedgerCode::from_static("clean");
static RESIDUE: LedgerCode = LedgerCode::from_static("residue");
static IRREVERSIBLE: LedgerCode = LedgerCode::from_static("irreversible");
static UNKNOWN: LedgerCode = LedgerCode::from_static("unknown");

static HARNESS_VERIFIED: LedgerCode = LedgerCode::from_static("harness_verified");
static CAPABILITY_DERIVED: LedgerCode = LedgerCode::from_static("capability_derived");
static PROBED: LedgerCode = LedgerCode::from_static("probed");
static DECLARED: LedgerCode = LedgerCode::from_static("declared");

static NO_EFFECT: LedgerCode = LedgerCode::from_static("no_effect");
static EFFECT: LedgerCode = LedgerCode::from_static("effect");
static AWAITING_AUTHORIZATION: LedgerCode = LedgerCode::from_static("awaiting_authorization");
static OTHER: LedgerCode = LedgerCode::from_static("other");

static TIMEOUT: LedgerCode = LedgerCode::from_static("timeout");
static TOOL_ERROR: LedgerCode = LedgerCode::from_static("tool_error");
static RERUN: LedgerCode = LedgerCode::from_static("rerun");
static INTERRUPTED: LedgerCode = LedgerCode::from_static("interrupted");

static PRECONDITION_ECHO: LedgerCode = LedgerCode::from_static("precondition_echo");
static LATE_EXPIRY: LedgerCode = LedgerCode::from_static("late_expiry");
static TOKEN_REFUSED: LedgerCode = LedgerCode::from_static("token_refused");

static OBSERVATION: LedgerCode = LedgerCode::from_static("observation");
static INTERLEAVING: LedgerCode = LedgerCode::from_static("interleaving");
static CAPTURE: LedgerCode = LedgerCode::from_static("capture");
static CAPABILITY: LedgerCode = LedgerCode::from_static("capability");
static SIDE_CHANNEL: LedgerCode = LedgerCode::from_static("side_channel");

static DELIVERED: LedgerCode = LedgerCode::from_static("delivered");

static RESTORED: LedgerCode = LedgerCode::from_static("restored");
static ALREADY_RESTORED: LedgerCode = LedgerCode::from_static("already_restored");
static FENCED: LedgerCode = LedgerCode::from_static("fenced");
static NOT_LANDED: LedgerCode = LedgerCode::from_static("not_landed");
static EXPIRED: LedgerCode = LedgerCode::from_static("expired");
static CONFLICT: LedgerCode = LedgerCode::from_static("conflict");
static ERASED: LedgerCode = LedgerCode::from_static("erased");
static NEEDS_AUTHORIZATION: LedgerCode = LedgerCode::from_static("needs_authorization");
static REFUSED: LedgerCode = LedgerCode::from_static("refused");
static UNSUPPORTED: LedgerCode = LedgerCode::from_static("unsupported");
static IN_DOUBT: LedgerCode = LedgerCode::from_static("in_doubt");

static NATIVE: LedgerCode = LedgerCode::from_static("native");
static MCP: LedgerCode = LedgerCode::from_static("mcp");

/// The code of a scope, such as `write`.
#[must_use]
pub const fn scope_code(scope: ToolEffect) -> &'static LedgerCode {
    match scope {
        ToolEffect::ReadOnly => &READ_ONLY,
        ToolEffect::Internal => &INTERNAL,
        ToolEffect::Write => &WRITE,
        ToolEffect::External => &EXTERNAL,
    }
}

/// The code of a class, such as `residue`.
#[must_use]
pub const fn reversibility_code(class: Reversibility) -> &'static LedgerCode {
    match class {
        Reversibility::Clean => &CLEAN,
        Reversibility::Residue => &RESIDUE,
        Reversibility::Irreversible => &IRREVERSIBLE,
        Reversibility::Unknown => &UNKNOWN,
    }
}

/// The code of the kind of a basis, such as `declared`.
///
/// A `probed` basis maps to its kind only. Its `evidence` text stays out.
#[must_use]
pub const fn basis_code(basis: &Basis) -> &'static LedgerCode {
    match basis {
        Basis::HarnessVerified => &HARNESS_VERIFIED,
        Basis::CapabilityDerived => &CAPABILITY_DERIVED,
        Basis::Probed { .. } => &PROBED,
        Basis::Declared => &DECLARED,
        Basis::Unknown => &UNKNOWN,
    }
}

/// The code of an outcome kind, such as `effect`.
///
/// The codes equal the outcome codes that the core OCSF status reads, such
/// as [`autumn_harvest::write_ledger::OUTCOME_EFFECT`].
#[must_use]
pub const fn outcome_code(kind: OutcomeKind) -> &'static LedgerCode {
    match kind {
        OutcomeKind::NoEffect => &NO_EFFECT,
        OutcomeKind::Effect => &EFFECT,
        OutcomeKind::Unknown => &UNKNOWN,
        OutcomeKind::AwaitingAuthorization => &AWAITING_AUTHORIZATION,
        OutcomeKind::Other => &OTHER,
    }
}

/// The code of the cause of an unknown outcome, such as `timeout`.
#[must_use]
pub const fn cause_code(cause: UnknownCause) -> &'static LedgerCode {
    match cause {
        UnknownCause::Timeout => &TIMEOUT,
        UnknownCause::ToolError => &TOOL_ERROR,
        UnknownCause::Rerun => &RERUN,
        UnknownCause::Interrupted => &INTERRUPTED,
        UnknownCause::Other => &OTHER,
    }
}

/// The code of a violation, such as `late_expiry`.
#[must_use]
pub const fn violation_code(violation: Violation) -> &'static LedgerCode {
    match violation {
        Violation::PreconditionEcho => &PRECONDITION_ECHO,
        Violation::LateExpiry => &LATE_EXPIRY,
        Violation::TokenRefused => &TOKEN_REFUSED,
        Violation::Unknown => &UNKNOWN,
    }
}

/// The code of the kind of a waiver, such as `native`.
#[must_use]
pub const fn waiver_code(waiver: &Waiver) -> &'static LedgerCode {
    match waiver {
        Waiver::Native { .. } => &NATIVE,
        Waiver::Mcp { .. } => &MCP,
        Waiver::Unknown => &UNKNOWN,
    }
}

/// The tag of a residue: its kind and its checked code.
#[must_use]
pub fn residue_tag(residue: &Residue) -> LedgerTag {
    let kind = match residue {
        Residue::Observation { .. } => &OBSERVATION,
        Residue::Interleaving { .. } => &INTERLEAVING,
        Residue::Capture { .. } => &CAPTURE,
        Residue::Capability { .. } => &CAPABILITY,
        Residue::SideChannel { .. } => &SIDE_CHANNEL,
        Residue::Unknown => &UNKNOWN,
    };
    LedgerTag::new(kind.clone(), checked(residue.code()))
}

/// The tag of an irreversible effect: its kind and its checked code.
#[must_use]
pub fn effect_tag(effect: &IrreversibleEffect) -> LedgerTag {
    let kind = match effect {
        IrreversibleEffect::Delivered { .. } => &DELIVERED,
        IrreversibleEffect::Unknown => &UNKNOWN,
    };
    LedgerTag::new(kind.clone(), checked(effect.code()))
}

/// The tag of a compensation status: its kind, and the checked code of a
/// refusal.
#[must_use]
pub fn compensation_tag(status: &CompensationStatus) -> LedgerTag {
    let (kind, code) = match status {
        CompensationStatus::Restored => (&RESTORED, None),
        CompensationStatus::AlreadyRestored => (&ALREADY_RESTORED, None),
        CompensationStatus::Fenced => (&FENCED, None),
        CompensationStatus::NotLanded => (&NOT_LANDED, None),
        CompensationStatus::Expired => (&EXPIRED, None),
        CompensationStatus::Conflict => (&CONFLICT, None),
        CompensationStatus::Erased => (&ERASED, None),
        CompensationStatus::NeedsAuthorization => (&NEEDS_AUTHORIZATION, None),
        CompensationStatus::Refused { code } => (&REFUSED, Some(code.as_str())),
        CompensationStatus::Unsupported => (&UNSUPPORTED, None),
        CompensationStatus::InDoubt => (&IN_DOUBT, None),
        CompensationStatus::Unknown => (&UNKNOWN, None),
    };
    LedgerTag::new(kind.clone(), checked(code))
}

/// The ledger class of a recorded call class. It carries every field but
/// the `evidence` text of a probed basis.
#[must_use]
pub fn ledger_class(class: &CallClass) -> LedgerClass {
    let mut mapped = LedgerClass::new(
        scope_code(class.scope).clone(),
        reversibility_code(class.class).clone(),
        basis_code(&class.basis).clone(),
    );
    mapped.declared = class
        .declared
        .map(|declared| reversibility_code(declared).clone());
    mapped.retriable = class.retriable;
    mapped.confined = class.confined;
    mapped
}

/// The ledger facts of an unknown outcome. It carries every field.
#[must_use]
pub fn ledger_unknown(facts: &UnknownOutcome) -> LedgerUnknown {
    LedgerUnknown::new(
        cause_code(facts.cause).clone(),
        facts.reconcilable,
        facts.attempt,
    )
}

/// The tags of `residue`, and whether the cap dropped any.
#[must_use]
pub fn residue_tags(residue: &[Residue]) -> (LedgerTags, bool) {
    let mut tags = Vec::new();
    for item in residue.iter().take(MAX_LEDGER_TAGS) {
        tags.push(residue_tag(item));
    }
    bounded_tags(tags, residue.len())
}

/// The tags of `effects`, and whether the cap dropped any.
#[must_use]
pub fn effect_tags(effects: &[IrreversibleEffect]) -> (LedgerTags, bool) {
    let mut tags = Vec::new();
    for item in effects.iter().take(MAX_LEDGER_TAGS) {
        tags.push(effect_tag(item));
    }
    bounded_tags(tags, effects.len())
}

/// The codes of `violations`, and whether the cap dropped any.
#[must_use]
pub fn violation_codes(violations: &[Violation]) -> (LedgerCodes, bool) {
    let mut codes = Vec::new();
    for item in violations.iter().take(MAX_LEDGER_TAGS) {
        codes.push(violation_code(*item).clone());
    }
    // The loop keeps at most the cap, so the check cannot fail.
    let truncated = violations.len() > MAX_LEDGER_TAGS;
    (LedgerCodes::new(codes).unwrap_or_default(), truncated)
}

/// The list of `tags`, cut from a source of `source_len` entries.
fn bounded_tags(tags: Vec<LedgerTag>, source_len: usize) -> (LedgerTags, bool) {
    // The callers keep at most the cap, so the check cannot fail.
    let truncated = source_len > MAX_LEDGER_TAGS;
    (LedgerTags::new(tags).unwrap_or_default(), truncated)
}

/// The checked code of a tool, or `None` when it fails the check.
fn checked(code: Option<&str>) -> Option<LedgerCode> {
    code.and_then(|text| LedgerCode::new(text).ok())
}

/// The write-path activities of the agent (issue #3073).
///
/// Each one stages one ledger entry per resolved step. [`write_ledger_config`]
/// names them all. The names are reserved for a codes-only row of a terminal
/// timeout or cancel. No engine path reads them yet, on either backend
/// (issue #3142).
pub const WRITE_PATH_ACTIVITIES: [&str; 4] = [
    "agent_tool_call",
    "agent_tool_effect",
    "agent_tool_reconcile",
    "agent_tool_compensate",
];

/// A write ledger config that seals each key under `root`, named
/// `root_id`, and names [`WRITE_PATH_ACTIVITIES`].
///
/// Pass it to `HarvestBuilder::write_ledger` on Postgres, or to
/// `SqliteRuntime::set_write_ledger` on `SQLite`.
///
/// # Errors
///
/// [`WriteLedgerError`] when an activity name is not a ledger code. Each
/// name is a fixed code, so this does not happen.
pub fn write_ledger_config(
    root_id: LedgerCode,
    root: LedgerRoot,
) -> Result<WriteLedgerConfig, WriteLedgerError> {
    let mut config = WriteLedgerConfig::new(root_id, root);
    for name in WRITE_PATH_ACTIVITIES {
        config = config.with_write_activity(name)?;
    }
    Ok(config)
}

/// Stage the ledger entry of one resolved call (issue #3073).
///
/// The entry holds the call ref, the tool, the outcome kind and the unknown
/// facts. It also holds the class, the residue, the irreversible effects and
/// the violations of `outcome`. The engine digests the tool input and the tool
/// result at commit. A list over the cap sets `truncated`.
///
/// The waiver field stays unset. The model turn records the waiver, and
/// the activity input does not carry it.
///
/// `resolved` says whether the name is a tool of the mandate that the
/// harness knows. The model chooses the name, so an unknown one can hold
/// personal data, and erasure never reaches a ledger row. So the entry
/// keeps the name only when `resolved` holds (R29).
///
/// With the switch off, the call does nothing. A refused entry is logged
/// and dropped, so the ledger never changes the result of the call.
pub fn stage_call(
    ctx: &ActivityContext,
    request: &ToolCallRequest,
    outcome: &ToolOutcome,
    resolved: bool,
) {
    let Some(mut entry) = ctx.write_ledger_entry(LedgerStep::Call) else {
        return;
    };
    entry.call = call_ref(ctx.execution_id(), request.step, &request.call.id);
    entry.tool = if resolved {
        LedgerId::new(&request.call.name).ok()
    } else {
        None
    };
    entry.outcome = outcome.kind.map(|kind| outcome_code(kind).clone());
    entry.unknown = outcome.unknown.as_ref().map(ledger_unknown);
    entry.class = outcome.class.as_ref().map(ledger_class);
    let (residue, residue_cut) = residue_tags(&outcome.residue);
    let (irreversible, effects_cut) = effect_tags(&outcome.irreversible);
    let (violations, violations_cut) = violation_codes(&outcome.violations);
    entry.residue = residue;
    entry.irreversible = irreversible;
    entry.violations = violations;
    entry.truncated = residue_cut || effects_cut || violations_cut;
    let input = serde_json::to_vec(&request.call.arguments).ok();
    let recorded = ctx.record_write(entry, input.as_deref(), Some(outcome.content.as_bytes()));
    if let Err(error) = recorded {
        tracing::warn!(%error, "the write ledger refused the entry of a call");
    }
}

/// Stage the ledger entry of one compensation (issue #3073).
///
/// The entry holds refs and codes only: the compensated call and the
/// status code. It carries no digest, so a compensation run never creates
/// a key (record section 5.3).
///
/// With the switch off, the call does nothing. A refused entry is logged
/// and dropped, so the ledger never changes the result of the compensation.
pub fn stage_compensation(
    ctx: &ActivityContext,
    request: &CompensateRequest,
    result: &Compensated,
) {
    let Some(mut entry) = ctx.write_ledger_entry(LedgerStep::Compensation) else {
        return;
    };
    entry.call = compensated_ref(&request.call);
    entry.compensation = Some(compensation_tag(&result.status));
    if let Err(error) = ctx.record_write(entry, None, None) {
        tracing::warn!(%error, "the write ledger refused the entry of a compensation");
    }
}

/// The ledger ref of the call `call_id` at `step` of `execution`, or `None`
/// when the provider id fails the id check.
fn call_ref(execution: ExecutionId, step: u32, call_id: &str) -> Option<LedgerCallRef> {
    let id = LedgerId::new(call_id).ok()?;
    Some(LedgerCallRef::new(execution, step, id))
}

/// The ledger ref of a compensated call, or `None` when a ref fails its
/// check.
fn compensated_ref(call: &CallRef) -> Option<LedgerCallRef> {
    let execution = call.exec.parse::<ExecutionId>().ok()?;
    call_ref(execution, call.step, &call.call_id)
}
