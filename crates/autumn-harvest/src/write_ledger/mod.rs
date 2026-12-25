//! The write ledger record and its OCSF shape (issue #3071, epic #2972).
//!
//! The write ledger is the opt-in evidence of agent writes for an auditor.
//! Phase 5 record section 5.1 holds its rules. This module is pure: it has
//! no database code and builds without the `db` feature. The Postgres store
//! and the SQLite store both keep a [`WriteLedgerEntry`], so each backend
//! stores and exports one shape.
//!
//! - A [`WriteLedgerEntry`] is one resolved tool step. It holds codes, ids,
//!   times and keyed digests only. It holds no payload and no plain hash of
//!   a value (R29). [`crate::ledger_digest`] computes each digest.
//! - Each code is a [`LedgerCode`] and each id is a [`LedgerId`]. Each type
//!   checks its length and its charset when it is built and when it is
//!   decoded. Each list holds at most [`MAX_LEDGER_TAGS`] entries.
//! - The agent crate maps its own types to codes. Core keeps only the
//!   outcome codes that the OCSF status reads, such as [`OUTCOME_EFFECT`].
//! - A [`WriteLedgerRecord`] is the exported form: an OCSF `API Activity`
//!   event with the `ai_operation` profile. Class, residue and waiver sit
//!   in the `harvest_write_ledger` extension, beside the [`LedgerStamp`].
//! - Each unset field serializes as `null`, and each empty list as `[]`.
//! - The record has no `proven_at` and no `canary_id` (issue #3069). A class
//!   carries the kind of its recorded basis only.
//!
//! [`LedgerRow`] maps an entry to the columns of one stored row and back
//! (issue #3072). The Postgres store is [`pg`]. The `SQLite` store lives in
//! `autumn-harvest-sqlite`, and both bind the same column values.
//!
//! [`WriteLedgerConfig`] is the opt-in switch (issue #3073). A write-path
//! activity stages its entries on its context, and the engine stores them
//! in the transaction that completes the attempt. [`StagedWrites`] and
//! [`plan_key`] hold the logic that both backends share.
//!
//! [`WriteLedgerExport`] turns on the export stream (issue #3074). The
//! claim gives each row a dense seq and a link of the keyed chain of
//! [`LedgerChainFold`], and [`deliver_ledger_claim`] sends one batch through
//! a [`WriteLedgerSink`]. Both backends call the same code. Each backend
//! only claims, stores and applies.

mod chain;
mod code;
mod entry;
mod export;
#[cfg(feature = "db")]
mod export_pg;
mod ocsf;
#[cfg(feature = "db")]
pub mod pg;
mod row;
mod stage;

#[cfg(test)]
mod chain_tests;
#[cfg(test)]
mod row_tests;
#[cfg(test)]
mod tests;

pub use chain::{
    LEDGER_CHAIN_DOMAIN, LEDGER_CHECKPOINT_DOMAIN, LEDGER_ENCODING_TAG, LedgerAnchor,
    LedgerChainFold, LedgerChainRefusal, LedgerChainRow, LedgerChainVerifier, LedgerCursorChain,
    LedgerLink, LedgerPosition, add_cursor_findings, canonical_ledger_entry, ledger_anchor,
    ledger_checkpoint_mac, ledger_link, reanchored_checkpoint,
};
pub use export::{
    LEDGER_FIRST_SEQ_HEADER, LEDGER_LAST_SEQ_HEADER, LEDGER_SHARD_HEADER, LEDGER_STREAM,
    LEDGER_STREAM_HEADER, LedgerClaim, LedgerCursorState, WriteLedgerBatch, WriteLedgerExport,
    WriteLedgerSink, apply_reserve, deliver_ledger_claim, ledger_export_headers, ledger_record,
    serialize_ledger_batch,
};

pub use code::{
    LedgerCode, LedgerCodes, LedgerId, LedgerTag, LedgerTags, MAX_LEDGER_CODE_BYTES,
    MAX_LEDGER_ID_BYTES, MAX_LEDGER_TAGS,
};
pub use entry::{LedgerCallRef, LedgerClass, LedgerStep, LedgerUnknown, WriteLedgerEntry};
#[cfg(feature = "db")]
pub(crate) use export_pg::export_once_via_pool;
pub use ocsf::{
    LedgerStamp, OCSF_ACTIVITY_OTHER, OCSF_CATEGORY_APPLICATION_ACTIVITY, OCSF_CLASS_API_ACTIVITY,
    OCSF_PROFILE_AI_OPERATION, OCSF_VERSION, OUTCOME_AWAITING_AUTHORIZATION, OUTCOME_EFFECT,
    OUTCOME_NO_EFFECT, OUTCOME_UNKNOWN, WRITE_LEDGER_EXTENSION, WRITE_LEDGER_EXTENSION_UID,
    WRITE_LEDGER_EXTENSION_VERSION, WRITE_LEDGER_STREAM, WriteLedgerRecord,
};
pub use row::{
    FLAG_CONFINED, FLAG_RECONCILABLE, FLAG_RETRIABLE, FLAG_TRUNCATED, LEDGER_FLAGS_MASK,
    LedgerExport, LedgerRow, LedgerRowStamp, MAX_LEDGER_ENTRIES_PER_ATTEMPT, StoredLedgerEntry,
    StoredLedgerKey, rows_of_attempt, step_name,
};
pub(crate) use stage::WriteLedgerSlot;
pub use stage::{
    AttemptIdentity, LedgerKeyPlan, NoDigest, StagedWrites, WireStagedWrite, WriteLedgerConfig,
    plan_key,
};

/// The digest role of the tool input of a call.
pub const ROLE_TOOL_ARGS: &str = "tool_args";

/// The digest role of the tool result of a call.
pub const ROLE_TOOL_RESULT: &str = "tool_result";

/// Why a ledger value or record is not valid.
///
/// No variant carries the refused text, so an error never leaks a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum WriteLedgerError {
    /// A code is empty or longer than [`MAX_LEDGER_CODE_BYTES`].
    #[error("a ledger code must be 1 to {MAX_LEDGER_CODE_BYTES} bytes, not {0}")]
    CodeLength(usize),
    /// A code holds a byte outside `a-z`, `0-9`, `_`, `.`, `:` and `-`.
    #[error("a ledger code holds only a-z, 0-9, _, ., : and -")]
    CodeCharset,
    /// An id is empty or longer than [`MAX_LEDGER_ID_BYTES`].
    #[error("a ledger id must be 1 to {MAX_LEDGER_ID_BYTES} bytes, not {0}")]
    IdLength(usize),
    /// An id holds a byte outside ASCII letters, digits, `_`, `.`, `:`, `/`
    /// and `-`.
    #[error("a ledger id holds only ASCII letters, digits, _, ., :, / and -")]
    IdCharset,
    /// A list holds more than [`MAX_LEDGER_TAGS`] entries.
    #[error("a ledger list holds at most {MAX_LEDGER_TAGS} entries, not {0}")]
    TooMany(usize),
    /// A step other than `call` carries a digest.
    #[error("only a call step carries a digest")]
    DigestOnCodeOnlyStep,
    /// A shard is negative.
    #[error("a ledger shard must not be negative, not {0}")]
    Shard(i32),
    /// A seq is below 1.
    #[error("a ledger seq starts at 1, not {0}")]
    Seq(i64),
    /// A top-level OCSF field disagrees with the extension.
    #[error("an OCSF field of the record disagrees with its extension")]
    Projection,
    /// A stored row, or a batch for the store, breaks the named rule. The
    /// rule names a column or a constraint, never a stored value.
    #[error("a write ledger row breaks the rule `{0}`")]
    Row(&'static str),
    /// The signing secret of the export is empty.
    #[error("the write ledger export needs a signing secret that is not empty")]
    EmptySecret,
    /// The attempt committed through `run_transactional`, so no commit is
    /// left to store the entry. Stage each entry before the commit.
    #[error(
        "the attempt committed through run_transactional, so a later write ledger entry has \
         no commit; stage each entry before the commit"
    )]
    AfterCommit,
    /// The cursor provisioning ran inside a caller transaction that is not
    /// READ COMMITTED. Its check would then read a snapshot from before its
    /// lock wait, so two shards could each create a cursor.
    #[error(
        "the write ledger cursor provisioning needs READ COMMITTED; call it outside a \
         transaction, or inside a READ COMMITTED one"
    )]
    ProvisionIsolation,
}
