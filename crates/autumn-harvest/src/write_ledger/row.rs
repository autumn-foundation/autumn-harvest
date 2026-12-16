//! The stored form of a ledger entry: the column values of one row.
//!
//! Both stores keep one [`WriteLedgerEntry`] in one row of
//! `harvest_write_ledger` (record section 5.2). This module maps an entry to
//! its column values and back, so the mapping lives once. The Postgres store
//! and the `SQLite` store only bind and read these values.
//!
//! - Each code, id and tag keeps its own column. No column holds JSON.
//! - The four booleans share one `flags` column, so the table stays narrow.
//! - A tag list is one text column. A tag is `kind` or `kind=code`, and one
//!   space separates two tags. Neither `=` nor a space is in the code
//!   charset, so the text has one reading.
//! - Each store keeps microseconds, the precision of a Postgres
//!   `timestamptz`. A finer time loses its sub-microsecond part on each
//!   backend alike.
//!
//! The decode checks each value again. A row that breaks a rule fails with
//! [`WriteLedgerError::Row`], which names the rule and no stored value.

use uuid::Uuid;

use super::WriteLedgerError;
use super::code::{LedgerCode, LedgerCodes, LedgerId, LedgerTag, LedgerTags};
use super::entry::{LedgerCallRef, LedgerClass, LedgerStep, LedgerUnknown, WriteLedgerEntry};
use crate::audit_chain::ChainHash;
use crate::ledger_digest::{LedgerDigest, SealedLedgerKey};
use crate::time::Timestamp;
use crate::types::{ActivityExecId, ExecutionId};

/// The most entries that one activity attempt stores.
///
/// `entry_index` runs from 0 to one less than this cap. A batch over the cap
/// fails closed and writes no row.
pub const MAX_LEDGER_ENTRIES_PER_ATTEMPT: usize = 64;

/// The `flags` bit of [`LedgerClass::retriable`].
pub const FLAG_RETRIABLE: i16 = 1;
/// The `flags` bit of [`LedgerClass::confined`].
pub const FLAG_CONFINED: i16 = 1 << 1;
/// The `flags` bit of [`LedgerUnknown::reconcilable`].
pub const FLAG_RECONCILABLE: i16 = 1 << 2;
/// The `flags` bit of [`WriteLedgerEntry::truncated`].
pub const FLAG_TRUNCATED: i16 = 1 << 3;
/// Every `flags` bit that a row may set.
pub const LEDGER_FLAGS_MASK: i16 =
    FLAG_RETRIABLE | FLAG_CONFINED | FLAG_RECONCILABLE | FLAG_TRUNCATED;

/// The separator of two tags or two codes in a list column.
const LIST_SEPARATOR: char = ' ';

/// The separator of the kind and the code of a tag.
const TAG_SEPARATOR: char = '=';

/// The column values of one `harvest_write_ledger` row, before the stamp.
///
/// Each store binds these values in this order. The Postgres store binds
/// `occurred_at_us` as a `timestamptz`. The `SQLite` store binds it as an
/// integer.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LedgerRow {
    /// The run of the entry.
    pub execution_id: Uuid,
    /// The activity invocation of the entry.
    pub activity_id: Uuid,
    /// The attempt of the activity.
    pub attempt: i64,
    /// The position of the entry in its attempt, from 0.
    pub entry_index: i32,
    /// The wire name of the step.
    pub step: &'static str,
    /// The activity type code.
    pub activity_type: String,
    /// The time of the step, in microseconds since the Unix epoch.
    pub occurred_at_us: i64,
    /// The run of the call.
    pub call_execution_id: Option<Uuid>,
    /// The step of the call in its run.
    pub call_step: Option<i64>,
    /// The provider id of the call.
    pub call_id: Option<String>,
    /// The tool name.
    pub tool: Option<String>,
    /// The outcome code.
    pub outcome: Option<String>,
    /// The cause of an unknown outcome.
    pub unknown_cause: Option<String>,
    /// The attempt that gave an unknown outcome.
    pub unknown_attempt: Option<i64>,
    /// The scope of the class.
    pub class_scope: Option<String>,
    /// The bound class.
    pub class_code: Option<String>,
    /// The declared class, when it differs.
    pub class_declared: Option<String>,
    /// The kind of the basis of the class.
    pub class_basis: Option<String>,
    /// The four booleans, as the `FLAG_*` bits.
    pub flags: i16,
    /// The residue tags, as list text.
    pub residue: String,
    /// The irreversible effect tags, as list text.
    pub irreversible: String,
    /// The violation codes, as list text.
    pub violations: String,
    /// The waiver kind.
    pub waiver: Option<String>,
    /// The compensation tag, as tag text.
    pub compensation: Option<String>,
    /// The keyed digest of the tool input.
    pub input_digest: Option<Vec<u8>>,
    /// The keyed digest of the tool result.
    pub output_digest: Option<Vec<u8>>,
}

/// The stamp columns of a row, as a store reads them.
///
/// All three are unset until the claim stamps the row, and all three are set
/// after it. A table check holds that rule on each backend.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LedgerRowStamp {
    /// The export seq.
    pub export_seq: Option<i64>,
    /// The link before the row.
    pub chain_prev: Option<Vec<u8>>,
    /// The link of the row.
    pub chain_hash: Option<Vec<u8>>,
}

/// The export stamp of a stored row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct LedgerExport {
    /// The dense export seq, from 1.
    pub seq: i64,
    /// The link before the row.
    pub chain_prev: ChainHash,
    /// The link of the row.
    pub chain_hash: ChainHash,
}

/// One entry as a store holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StoredLedgerEntry {
    /// The entry, with every field that went in.
    pub entry: WriteLedgerEntry,
    /// The position of the entry in its attempt, from 0.
    pub entry_index: u32,
    /// The export stamp. `None` until the claim stamps the row.
    pub export: Option<LedgerExport>,
}

/// The digest key row of one run.
///
/// The `Debug` output of a sealed key is redacted by [`SealedLedgerKey`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredLedgerKey {
    /// The sealed key, and the id of the root that sealed it.
    Live {
        /// The id of the deployment root.
        root_id: LedgerCode,
        /// The key, sealed under that root.
        sealed: SealedLedgerKey,
    },
    /// The key is destroyed. The row holds no key material, and it keeps a
    /// later insert from adding a fresh key for the run.
    Destroyed,
}

impl StoredLedgerKey {
    /// Decode the `root_id` and `sealed_key` columns of a key row.
    ///
    /// # Errors
    ///
    /// [`WriteLedgerError::Row`] when one column is set and the other is
    /// not, or when a value fails its check.
    pub fn from_columns(
        root_id: Option<String>,
        sealed_key: Option<Vec<u8>>,
    ) -> Result<Self, WriteLedgerError> {
        match (root_id, sealed_key) {
            (None, None) => Ok(Self::Destroyed),
            (Some(root_id), Some(sealed)) => Ok(Self::Live {
                root_id: LedgerCode::new(&root_id).map_err(|_| WriteLedgerError::Row("root_id"))?,
                sealed: SealedLedgerKey::from_bytes(&sealed)
                    .map_err(|_| WriteLedgerError::Row("sealed_key"))?,
            }),
            _ => Err(WriteLedgerError::Row("key_marker")),
        }
    }
}

/// The rows of the entries of one attempt, in order.
///
/// Each store calls this before it sends any SQL. So a refused batch writes
/// no row on either backend.
///
/// # Errors
///
/// - [`WriteLedgerError::Row`] when the entries name more than one attempt,
///   or when they are more than [`MAX_LEDGER_ENTRIES_PER_ATTEMPT`].
/// - Each error of [`LedgerRow::from_entry`].
pub fn rows_of_attempt(entries: &[WriteLedgerEntry]) -> Result<Vec<LedgerRow>, WriteLedgerError> {
    if entries.len() > MAX_LEDGER_ENTRIES_PER_ATTEMPT {
        return Err(WriteLedgerError::Row("entries_per_attempt"));
    }
    let mut rows = Vec::with_capacity(entries.len());
    let mut first: Option<&WriteLedgerEntry> = None;
    for (index, entry) in entries.iter().enumerate() {
        if let Some(head) = first {
            let same = head.execution_id == entry.execution_id
                && head.activity_id == entry.activity_id
                && head.attempt == entry.attempt;
            if !same {
                return Err(WriteLedgerError::Row("one_attempt"));
            }
        } else {
            first = Some(entry);
        }
        rows.push(LedgerRow::from_entry(entry, index)?);
    }
    Ok(rows)
}

impl LedgerRow {
    /// A row of `step` for `activity_id` of `execution_id`, with every other
    /// column at zero, empty or unset.
    ///
    /// A store fills the other public columns from what it reads, then
    /// calls [`Self::into_stored`], which checks each one.
    #[must_use]
    pub const fn new(execution_id: Uuid, activity_id: Uuid, step: &'static str) -> Self {
        Self {
            execution_id,
            activity_id,
            attempt: 0,
            entry_index: 0,
            step,
            activity_type: String::new(),
            occurred_at_us: 0,
            call_execution_id: None,
            call_step: None,
            call_id: None,
            tool: None,
            outcome: None,
            unknown_cause: None,
            unknown_attempt: None,
            class_scope: None,
            class_code: None,
            class_declared: None,
            class_basis: None,
            flags: 0,
            residue: String::new(),
            irreversible: String::new(),
            violations: String::new(),
            waiver: None,
            compensation: None,
            input_digest: None,
            output_digest: None,
        }
    }

    /// The column values of `entry` at `entry_index` of its attempt.
    ///
    /// # Errors
    ///
    /// - [`WriteLedgerError::DigestOnCodeOnlyStep`] from
    ///   [`WriteLedgerEntry::check`].
    /// - [`WriteLedgerError::Row`] when `entry_index` is not below
    ///   [`MAX_LEDGER_ENTRIES_PER_ATTEMPT`].
    pub fn from_entry(
        entry: &WriteLedgerEntry,
        entry_index: usize,
    ) -> Result<Self, WriteLedgerError> {
        entry.check()?;
        if entry_index >= MAX_LEDGER_ENTRIES_PER_ATTEMPT {
            return Err(WriteLedgerError::Row("entry_index"));
        }
        let entry_index =
            i32::try_from(entry_index).map_err(|_| WriteLedgerError::Row("entry_index"))?;
        let mut flags = 0;
        if entry.truncated {
            flags |= FLAG_TRUNCATED;
        }
        if entry.unknown.as_ref().is_some_and(|u| u.reconcilable) {
            flags |= FLAG_RECONCILABLE;
        }
        if let Some(class) = &entry.class {
            if class.retriable {
                flags |= FLAG_RETRIABLE;
            }
            if class.confined {
                flags |= FLAG_CONFINED;
            }
        }
        let class = entry.class.as_ref();
        Ok(Self {
            execution_id: entry.execution_id.as_uuid(),
            activity_id: entry.activity_id.as_uuid(),
            attempt: i64::from(entry.attempt),
            entry_index,
            step: entry.step.as_str(),
            activity_type: entry.activity_type.as_str().to_owned(),
            occurred_at_us: micros(entry.occurred_at),
            call_execution_id: entry.call.as_ref().map(|c| c.execution_id.as_uuid()),
            call_step: entry.call.as_ref().map(|c| i64::from(c.step)),
            call_id: entry.call.as_ref().map(|c| c.call_id.as_str().to_owned()),
            tool: entry.tool.as_ref().map(|t| t.as_str().to_owned()),
            outcome: entry.outcome.as_ref().map(code_text),
            unknown_cause: entry.unknown.as_ref().map(|u| u.cause.as_str().to_owned()),
            unknown_attempt: entry.unknown.as_ref().map(|u| i64::from(u.attempt)),
            class_scope: class.map(|c| c.scope.as_str().to_owned()),
            class_code: class.map(|c| c.class.as_str().to_owned()),
            class_declared: class.and_then(|c| c.declared.as_ref().map(code_text)),
            class_basis: class.map(|c| c.basis.as_str().to_owned()),
            flags,
            residue: tags_text(entry.residue.as_slice()),
            irreversible: tags_text(entry.irreversible.as_slice()),
            violations: codes_text(entry.violations.as_slice()),
            waiver: entry.waiver.as_ref().map(code_text),
            compensation: entry.compensation.as_ref().map(tag_text),
            input_digest: entry.input_digest.as_ref().map(|d| d.as_bytes().to_vec()),
            output_digest: entry.output_digest.as_ref().map(|d| d.as_bytes().to_vec()),
        })
    }

    /// Decode the row and its stamp back into a stored entry.
    ///
    /// # Errors
    ///
    /// [`WriteLedgerError::Row`] when a value fails its check, or when two
    /// columns break a rule that spans them. Each error of
    /// [`WriteLedgerEntry::check`].
    pub fn into_stored(self, stamp: LedgerRowStamp) -> Result<StoredLedgerEntry, WriteLedgerError> {
        if self.flags & !LEDGER_FLAGS_MASK != 0 {
            return Err(WriteLedgerError::Row("flags"));
        }
        let step = step_of(self.step)?;
        let mut entry = WriteLedgerEntry::new(
            ExecutionId::from_uuid(self.execution_id),
            ActivityExecId::from_uuid(self.activity_id),
            code_of(&self.activity_type, "activity_type")?,
            u32_of(self.attempt, "attempt")?,
            step,
            Timestamp::from_microsecond(self.occurred_at_us)
                .map_err(|_| WriteLedgerError::Row("occurred_at"))?,
        );
        entry.call = match (self.call_execution_id, self.call_step, self.call_id) {
            (None, None, None) => None,
            (Some(execution), Some(step), Some(call_id)) => Some(LedgerCallRef::new(
                ExecutionId::from_uuid(execution),
                u32_of(step, "call_step")?,
                id_of(&call_id, "call_id")?,
            )),
            _ => return Err(WriteLedgerError::Row("call")),
        };
        entry.tool = self.tool.map(|t| id_of(&t, "tool")).transpose()?;
        entry.outcome = opt_code(self.outcome, "outcome")?;
        let reconcilable = self.flags & FLAG_RECONCILABLE != 0;
        entry.unknown = match (self.unknown_cause, self.unknown_attempt) {
            (None, None) if !reconcilable => None,
            (Some(cause), Some(attempt)) => Some(LedgerUnknown::new(
                code_of(&cause, "unknown_cause")?,
                reconcilable,
                u32_of(attempt, "unknown_attempt")?,
            )),
            _ => return Err(WriteLedgerError::Row("unknown")),
        };
        let class_flags = self.flags & (FLAG_RETRIABLE | FLAG_CONFINED);
        entry.class = match (self.class_scope, self.class_code, self.class_basis) {
            (None, None, None) if class_flags == 0 && self.class_declared.is_none() => None,
            (Some(scope), Some(class), Some(basis)) => {
                let mut built = LedgerClass::new(
                    code_of(&scope, "class_scope")?,
                    code_of(&class, "class_code")?,
                    code_of(&basis, "class_basis")?,
                );
                built.declared = opt_code(self.class_declared, "class_declared")?;
                built.retriable = self.flags & FLAG_RETRIABLE != 0;
                built.confined = self.flags & FLAG_CONFINED != 0;
                Some(built)
            }
            _ => return Err(WriteLedgerError::Row("class")),
        };
        entry.residue = LedgerTags::new(tags_of(&self.residue, "residue")?)
            .map_err(|_| WriteLedgerError::Row("residue"))?;
        entry.irreversible = LedgerTags::new(tags_of(&self.irreversible, "irreversible")?)
            .map_err(|_| WriteLedgerError::Row("irreversible"))?;
        entry.violations = LedgerCodes::new(codes_of(&self.violations, "violations")?)
            .map_err(|_| WriteLedgerError::Row("violations"))?;
        entry.waiver = opt_code(self.waiver, "waiver")?;
        entry.compensation = self
            .compensation
            .map(|t| tag_of(&t, "compensation"))
            .transpose()?;
        entry.input_digest = opt_digest(self.input_digest, "input_digest")?;
        entry.output_digest = opt_digest(self.output_digest, "output_digest")?;
        entry.truncated = self.flags & FLAG_TRUNCATED != 0;
        entry.check()?;
        let entry_index = u32::try_from(self.entry_index)
            .ok()
            .filter(|i| (*i as usize) < MAX_LEDGER_ENTRIES_PER_ATTEMPT)
            .ok_or(WriteLedgerError::Row("entry_index"))?;
        Ok(StoredLedgerEntry {
            entry,
            entry_index,
            export: export_of(stamp)?,
        })
    }
}

/// The microseconds of `at` since the Unix epoch.
fn micros(at: Timestamp) -> i64 {
    at.as_microsecond()
}

fn step_of(text: &str) -> Result<LedgerStep, WriteLedgerError> {
    for step in LedgerStep::ALL {
        if step.as_str() == text {
            return Ok(step);
        }
    }
    Err(WriteLedgerError::Row("step"))
}

/// The wire name of `step`, as a store reads it back.
///
/// A store reads the step as text, and [`LedgerRow::step`] holds a static
/// name. This maps a read name to that static name.
///
/// # Errors
///
/// [`WriteLedgerError::Row`] when `text` names no step.
pub fn step_name(text: &str) -> Result<&'static str, WriteLedgerError> {
    step_of(text).map(LedgerStep::as_str)
}

fn u32_of(value: i64, rule: &'static str) -> Result<u32, WriteLedgerError> {
    u32::try_from(value).map_err(|_| WriteLedgerError::Row(rule))
}

fn code_of(text: &str, rule: &'static str) -> Result<LedgerCode, WriteLedgerError> {
    LedgerCode::new(text).map_err(|_| WriteLedgerError::Row(rule))
}

fn opt_code(
    text: Option<String>,
    rule: &'static str,
) -> Result<Option<LedgerCode>, WriteLedgerError> {
    text.map(|t| code_of(&t, rule)).transpose()
}

fn id_of(text: &str, rule: &'static str) -> Result<LedgerId, WriteLedgerError> {
    LedgerId::new(text).map_err(|_| WriteLedgerError::Row(rule))
}

fn opt_digest(
    bytes: Option<Vec<u8>>,
    rule: &'static str,
) -> Result<Option<LedgerDigest>, WriteLedgerError> {
    bytes
        .map(|b| LedgerDigest::from_bytes(&b).map_err(|_| WriteLedgerError::Row(rule)))
        .transpose()
}

fn code_text(code: &LedgerCode) -> String {
    code.as_str().to_owned()
}

fn tag_text(tag: &LedgerTag) -> String {
    tag.code.as_ref().map_or_else(
        || tag.kind.as_str().to_owned(),
        |code| format!("{}{TAG_SEPARATOR}{}", tag.kind.as_str(), code.as_str()),
    )
}

fn tags_text(tags: &[LedgerTag]) -> String {
    let mut text = String::new();
    for tag in tags {
        if !text.is_empty() {
            text.push(LIST_SEPARATOR);
        }
        text.push_str(&tag_text(tag));
    }
    text
}

fn codes_text(codes: &[LedgerCode]) -> String {
    let mut text = String::new();
    for code in codes {
        if !text.is_empty() {
            text.push(LIST_SEPARATOR);
        }
        text.push_str(code.as_str());
    }
    text
}

fn tag_of(text: &str, rule: &'static str) -> Result<LedgerTag, WriteLedgerError> {
    match text.split_once(TAG_SEPARATOR) {
        None => Ok(LedgerTag::new(code_of(text, rule)?, None)),
        Some((kind, code)) => Ok(LedgerTag::new(
            code_of(kind, rule)?,
            Some(code_of(code, rule)?),
        )),
    }
}

fn tags_of(text: &str, rule: &'static str) -> Result<Vec<LedgerTag>, WriteLedgerError> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut tags = Vec::new();
    for part in text.split(LIST_SEPARATOR) {
        tags.push(tag_of(part, rule)?);
    }
    Ok(tags)
}

fn codes_of(text: &str, rule: &'static str) -> Result<Vec<LedgerCode>, WriteLedgerError> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut codes = Vec::new();
    for part in text.split(LIST_SEPARATOR) {
        codes.push(code_of(part, rule)?);
    }
    Ok(codes)
}

fn hash_of(bytes: &[u8], rule: &'static str) -> Result<ChainHash, WriteLedgerError> {
    ChainHash::try_from(bytes).map_err(|_| WriteLedgerError::Row(rule))
}

fn export_of(stamp: LedgerRowStamp) -> Result<Option<LedgerExport>, WriteLedgerError> {
    match (stamp.export_seq, stamp.chain_prev, stamp.chain_hash) {
        (None, None, None) => Ok(None),
        (Some(seq), Some(prev), Some(hash)) if seq >= 1 => Ok(Some(LedgerExport {
            seq,
            chain_prev: hash_of(&prev, "chain_prev")?,
            chain_hash: hash_of(&hash, "chain_hash")?,
        })),
        _ => Err(WriteLedgerError::Row("stamp")),
    }
}
