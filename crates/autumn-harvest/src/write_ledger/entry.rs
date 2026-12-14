//! The ledger entry: one resolved tool step, as codes, ids and digests.

use serde::{Deserialize, Serialize};

use super::WriteLedgerError;
use super::code::{LedgerCode, LedgerCodes, LedgerId, LedgerTag, LedgerTags};
use crate::ledger_digest::LedgerDigest;
use crate::time::Timestamp;
use crate::types::{ActivityExecId, ExecutionId};

/// The kind of step that a ledger entry records.
///
/// The engine owns this vocabulary, so it is a closed enum. A value that
/// this binary does not know fails the decode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LedgerStep {
    /// One resolved tool call. Only this step carries digests.
    Call,
    /// One compensation of an earlier call. It holds refs and codes only.
    Compensation,
    /// A write-path activity that timed out. It holds codes only.
    Timeout,
    /// A write-path activity that was cancelled. It holds codes only.
    Cancel,
}

impl LedgerStep {
    /// Every step, in declaration order.
    pub const ALL: [Self; 4] = [Self::Call, Self::Compensation, Self::Timeout, Self::Cancel];

    /// The wire name, such as `call`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Call => "call",
            Self::Compensation => "compensation",
            Self::Timeout => "timeout",
            Self::Cancel => "cancel",
        }
    }

    /// Whether an entry of this step may carry a digest.
    ///
    /// A compensation creates no key (record section 5.3). A timeout or a
    /// cancel row is written by the engine with no key at hand.
    #[must_use]
    pub const fn carries_digests(self) -> bool {
        matches!(self, Self::Call)
    }
}

/// The identity of one agent call: its run, its step and its provider id.
///
/// Provenance is keyed by identity, never by a value that two calls can
/// share. A compensation entry names the call that it compensates, so its
/// `execution_id` is the run of that call.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerCallRef {
    /// The run that made the call.
    pub execution_id: ExecutionId,
    /// The step of the call in its run.
    pub step: u32,
    /// The provider id of the call.
    pub call_id: LedgerId,
}

impl LedgerCallRef {
    /// The call `call_id` at `step` of the run `execution_id`.
    #[must_use]
    pub const fn new(execution_id: ExecutionId, step: u32, call_id: LedgerId) -> Self {
        Self {
            execution_id,
            step,
            call_id,
        }
    }
}

/// The recorded class of one call, as codes.
///
/// `basis` is the kind of the recorded basis only. The `evidence` text of a
/// `probed` basis never reaches the ledger (issue #3069).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct LedgerClass {
    /// Who can see the change, such as `write`.
    pub scope: LedgerCode,
    /// The bound class, such as `residue`.
    pub class: LedgerCode,
    /// The class that the tool declared, or `None` when it equals `class`.
    pub declared: Option<LedgerCode>,
    /// The kind of the recorded basis, such as `declared`.
    pub basis: LedgerCode,
    /// The effective R eligibility of the call.
    pub retriable: bool,
    /// Whether every effect of the call stays in the workspace of the run.
    pub confined: bool,
}

impl LedgerClass {
    /// The class `class` of `scope` on `basis`, with no separate declared
    /// class, no R eligibility and no confinement.
    #[must_use]
    pub const fn new(scope: LedgerCode, class: LedgerCode, basis: LedgerCode) -> Self {
        Self {
            scope,
            class,
            declared: None,
            basis,
            retriable: false,
            confined: false,
        }
    }
}

/// The facts of an outcome whose effect nobody knows, as codes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerUnknown {
    /// Why the effect is unknown, such as `timeout`.
    pub cause: LedgerCode,
    /// Whether a reconcile call can find out whether the effect landed.
    pub reconcilable: bool,
    /// The attempt of the call that gave the unknown outcome.
    pub attempt: u32,
}

impl LedgerUnknown {
    /// The facts of an unknown outcome with `cause` at `attempt`.
    #[must_use]
    pub const fn new(cause: LedgerCode, reconcilable: bool, attempt: u32) -> Self {
        Self {
            cause,
            reconcilable,
            attempt,
        }
    }
}

/// One resolved tool step of the write ledger (record section 5.1).
///
/// It holds codes, ids, times and keyed digests only (R29). Each `Option`
/// serializes as `null`, and each list as `[]`, so a receiver sees one
/// object shape. A store keeps exactly these fields, and the chain covers
/// them. Every backend stores the same shape.
///
/// [`Self::check`] holds the rule that no other type can: only a
/// [`LedgerStep::Call`] entry carries a digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct WriteLedgerEntry {
    /// The run that the entry belongs to. Its key signs the digests.
    pub execution_id: ExecutionId,
    /// The activity invocation that resolved the step. It is stable across
    /// the attempts of the activity.
    pub activity_id: ActivityExecId,
    /// The registered type name of that activity.
    pub activity_type: LedgerCode,
    /// The attempt of the activity that resolved the step.
    pub attempt: u32,
    /// The kind of step.
    pub step: LedgerStep,
    /// When the step resolved, read from the event that resolved it.
    pub occurred_at: Timestamp,
    /// The agent call. A compensation names the call that it compensates.
    /// An engine timeout or cancel row has none.
    pub call: Option<LedgerCallRef>,
    /// The name of the tool.
    pub tool: Option<LedgerId>,
    /// The outcome kind of the call, such as `effect`.
    pub outcome: Option<LedgerCode>,
    /// The facts of an `unknown` outcome.
    pub unknown: Option<LedgerUnknown>,
    /// The recorded class of the call at decision time.
    pub class: Option<LedgerClass>,
    /// The residues that the call left behind.
    pub residue: LedgerTags,
    /// The irreversible effects that the call reports.
    pub irreversible: LedgerTags,
    /// The breaches of the tool contract that the harness found.
    pub violations: LedgerCodes,
    /// The kind of the waiver that lowered the cell of the call, such as
    /// `native`. `None` when no waiver applied.
    pub waiver: Option<LedgerCode>,
    /// The status of a compensation step, such as `restored`.
    pub compensation: Option<LedgerTag>,
    /// The keyed digest of the tool input. A call step only.
    pub input_digest: Option<LedgerDigest>,
    /// The keyed digest of the tool result. A call step only.
    pub output_digest: Option<LedgerDigest>,
    /// Whether a source list held more than the cap, so some codes are
    /// missing.
    pub truncated: bool,
}

impl WriteLedgerEntry {
    /// An entry of `step` for one attempt of `activity_id`, with every
    /// optional field unset and every list empty.
    ///
    /// The type is `#[non_exhaustive]`, so a later field does not break a
    /// caller. Set a public field after the call.
    #[must_use]
    pub fn new(
        execution_id: ExecutionId,
        activity_id: ActivityExecId,
        activity_type: LedgerCode,
        attempt: u32,
        step: LedgerStep,
        occurred_at: Timestamp,
    ) -> Self {
        Self {
            execution_id,
            activity_id,
            activity_type,
            attempt,
            step,
            occurred_at,
            call: None,
            tool: None,
            outcome: None,
            unknown: None,
            class: None,
            residue: LedgerTags::default(),
            irreversible: LedgerTags::default(),
            violations: LedgerCodes::default(),
            waiver: None,
            compensation: None,
            input_digest: None,
            output_digest: None,
            truncated: false,
        }
    }

    /// Check the rules that span fields.
    ///
    /// The field types already check each code, id and list. A store calls
    /// this before an insert, and a receiver calls it after a decode.
    ///
    /// # Errors
    ///
    /// [`WriteLedgerError::DigestOnCodeOnlyStep`] when a step other than
    /// [`LedgerStep::Call`] carries a digest.
    pub const fn check(&self) -> Result<(), WriteLedgerError> {
        let digested = self.input_digest.is_some() || self.output_digest.is_some();
        if digested && !self.step.carries_digests() {
            return Err(WriteLedgerError::DigestOnCodeOnlyStep);
        }
        Ok(())
    }
}
