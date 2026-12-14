//! The keyed chain of the write ledger stream (issue #3074).
//!
//! The ledger stream has its own dense seq and its own keyed chain on each
//! shard (record section 5.2). This module holds the chain logic once, so
//! the Postgres store and the `SQLite` store stamp and verify the same bytes.
//! A backend only reads and writes rows.
//!
//! # What one link holds
//!
//! `chain_hash = HMAC-SHA256(key, LEDGER_CHAIN_DOMAIN || chain_prev ||
//! canonical(entry))`. The canonical bytes start with the encoding tag
//! [`LEDGER_ENCODING_TAG`]. A later encoding gets a new tag, so it never
//! changes an old link. The canonical bytes also hold the stream id, the
//! shard and the seq, so a record cannot move to another position.
//!
//! The chain covers the keyed digests and the codes of each entry, never a
//! payload. It never covers `harvest_events`, because the two sanctioned
//! writers rewrite `event_data`.
//!
//! The domains differ from the audit chain domains. So a ledger link never
//! verifies as an audit link, even under one key.
//!
//! # The checkpoint
//!
//! The cursor holds an [`ChainCheckpoint`] under a MAC with
//! [`LEDGER_CHECKPOINT_DOMAIN`]. The MAC also binds the stream id and the
//! shard. A writer without the key cannot move the head, so the verifier
//! finds a deleted tail.
//!
//! The ledger has no retention of rows. So each gap in the seq is a finding.

use hmac::{Hmac, Mac as _};
use sha2::Sha256;

use super::WriteLedgerError;
use super::code::LedgerCode;
use super::entry::WriteLedgerEntry;
use super::row::LedgerRow;
use crate::audit_chain::{
    AuditChainKey, ChainCheckpoint, ChainFinding, ChainHash, ChainReport, GENESIS, KnownLink,
    keyed_mac,
};
use crate::completion_callback::CallbackSecret;
use crate::ledger_digest::constant_time_eq;
use crate::time::Timestamp;

/// The domain of a ledger chain link.
pub const LEDGER_CHAIN_DOMAIN: &[u8] = b"harvest-write-ledger-chain-v1";

/// The domain of the MAC of a ledger checkpoint.
pub const LEDGER_CHECKPOINT_DOMAIN: &[u8] = b"harvest-write-ledger-checkpoint-v1";

/// The first field of the canonical bytes of an entry.
///
/// A later encoding uses a new tag. An old link then keeps its bytes, and a
/// verifier picks the encoding by the tag of the record version.
pub const LEDGER_ENCODING_TAG: &str = "harvest-write-ledger-entry-v1";

/// The length marker of an absent field.
const ABSENT: u32 = u32::MAX;

/// The position of a record in its stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LedgerPosition<'a> {
    /// The stream id.
    pub stream_id: &'a LedgerCode,
    /// The shard whose database holds the row. Each `SQLite` file is 0.
    pub shard: i32,
    /// The dense seq, from 1.
    pub seq: i64,
}

/// The canonical bytes of `entry` at `position`, as the chain MAC covers
/// them.
///
/// Each field is a big-endian `u32` length, then its bytes. An absent field
/// is the length `u32::MAX` with no bytes. The field order is fixed:
///
/// 1. [`LEDGER_ENCODING_TAG`], the stream id, the shard and the seq;
/// 2. the run, the activity, the attempt, the step, the activity type and
///    the time in microseconds;
/// 3. the call run, the call step, the call id and the tool;
/// 4. the outcome, the unknown cause and the unknown attempt;
/// 5. the class scope, the class, the declared class and the basis;
/// 6. the flags, the residue, the irreversible tags and the violations;
/// 7. the waiver, the compensation and the two digests in lowercase hex.
///
/// A number is decimal text. A list is the text of its stored column. The
/// position of the entry in its attempt is not in the bytes, because the
/// exported record does not carry it.
///
/// # Errors
///
/// The errors of [`LedgerRow::from_entry`].
pub fn canonical_ledger_entry(
    position: LedgerPosition<'_>,
    entry: &WriteLedgerEntry,
) -> Result<Vec<u8>, WriteLedgerError> {
    let mut out = Vec::with_capacity(512);
    for_each_chunk(position, entry, |chunk| out.extend_from_slice(chunk))?;
    Ok(out)
}

/// The link of `entry` at `position` after `prev`.
///
/// # Errors
///
/// The errors of [`canonical_ledger_entry`].
pub fn ledger_link(
    key: &CallbackSecret,
    prev: &ChainHash,
    position: LedgerPosition<'_>,
    entry: &WriteLedgerEntry,
) -> Result<ChainHash, WriteLedgerError> {
    link_with(&keyed_mac(key), prev, position, entry)
}

/// [`ledger_link`] with a key that [`keyed_mac`] already set up.
fn link_with(
    keyed: &Hmac<Sha256>,
    prev: &ChainHash,
    position: LedgerPosition<'_>,
    entry: &WriteLedgerEntry,
) -> Result<ChainHash, WriteLedgerError> {
    let mut mac = keyed.clone();
    mac.update(LEDGER_CHAIN_DOMAIN);
    mac.update(prev);
    for_each_chunk(position, entry, |chunk| mac.update(chunk))?;
    Ok(mac.finalize().into_bytes().into())
}

/// Feed the canonical bytes to `sink`, in order, in pieces.
fn for_each_chunk(
    position: LedgerPosition<'_>,
    entry: &WriteLedgerEntry,
    mut sink: impl FnMut(&[u8]),
) -> Result<(), WriteLedgerError> {
    // The row form holds the canonical text of each column. The position in
    // the attempt is not encoded, so any valid index serves here.
    let row = LedgerRow::from_entry(entry, 0)?;
    let numbers = [
        position.shard.to_string(),
        position.seq.to_string(),
        row.attempt.to_string(),
        row.occurred_at_us.to_string(),
        row.flags.to_string(),
    ];
    let execution = row.execution_id.hyphenated().to_string();
    let activity = row.activity_id.hyphenated().to_string();
    let call_execution = row.call_execution_id.map(|id| id.hyphenated().to_string());
    let call_step = row.call_step.map(|step| step.to_string());
    let unknown_attempt = row.unknown_attempt.map(|attempt| attempt.to_string());
    let input = entry
        .input_digest
        .as_ref()
        .map(crate::ledger_digest::LedgerDigest::to_hex);
    let output = entry
        .output_digest
        .as_ref()
        .map(crate::ledger_digest::LedgerDigest::to_hex);
    let fields: [Option<&str>; 29] = [
        Some(LEDGER_ENCODING_TAG),
        Some(position.stream_id.as_str()),
        Some(&numbers[0]),
        Some(&numbers[1]),
        Some(&execution),
        Some(&activity),
        Some(&numbers[2]),
        Some(row.step),
        Some(&row.activity_type),
        Some(&numbers[3]),
        call_execution.as_deref(),
        call_step.as_deref(),
        row.call_id.as_deref(),
        row.tool.as_deref(),
        row.outcome.as_deref(),
        row.unknown_cause.as_deref(),
        unknown_attempt.as_deref(),
        row.class_scope.as_deref(),
        row.class_code.as_deref(),
        row.class_declared.as_deref(),
        row.class_basis.as_deref(),
        Some(&numbers[4]),
        Some(&row.residue),
        Some(&row.irreversible),
        Some(&row.violations),
        row.waiver.as_deref(),
        row.compensation.as_deref(),
        input.as_deref(),
        output.as_deref(),
    ];
    for field in fields {
        match field {
            Some(text) => {
                // Each field is a code, an id, a number or a short list, so
                // it is far below 4 GiB.
                let len = u32::try_from(text.len()).unwrap_or(ABSENT - 1);
                sink(&len.to_be_bytes());
                sink(text.as_bytes());
            }
            None => sink(&ABSENT.to_be_bytes()),
        }
    }
    Ok(())
}

/// The MAC that binds `checkpoint` to `stream_id` and `shard` under `key`.
#[must_use]
pub fn ledger_checkpoint_mac(
    key: &CallbackSecret,
    stream_id: &LedgerCode,
    shard: i32,
    checkpoint: &ChainCheckpoint,
) -> ChainHash {
    let mut mac = keyed_mac(key);
    mac.update(LEDGER_CHECKPOINT_DOMAIN);
    // A code is at most 64 bytes, so its length fits one byte.
    let stream = stream_id.as_str().as_bytes();
    mac.update(&[u8::try_from(stream.len()).unwrap_or(u8::MAX)]);
    mac.update(stream);
    mac.update(&shard.to_be_bytes());
    mac.update(&checkpoint.start_seq.to_be_bytes());
    mac.update(&checkpoint.head_seq.to_be_bytes());
    mac.update(&checkpoint.head);
    mac.update(&checkpoint.newest_at.as_microsecond().to_be_bytes());
    mac.finalize().into_bytes().into()
}

/// The chain columns of a cursor row, as a store reads them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LedgerCursorChain {
    /// `chain_start_seq`.
    pub start_seq: Option<i64>,
    /// `chain_head_seq`.
    pub head_seq: Option<i64>,
    /// `chain_head`.
    pub head: Option<Vec<u8>>,
    /// `chain_newest_at`.
    pub newest_at: Option<Timestamp>,
    /// `chain_mac`.
    pub mac: Option<Vec<u8>>,
}

impl LedgerCursorChain {
    /// The columns of `checkpoint` and its MAC under the active key.
    #[must_use]
    pub fn signed(
        key: &AuditChainKey,
        stream_id: &LedgerCode,
        shard: i32,
        checkpoint: &ChainCheckpoint,
    ) -> Self {
        let mac = ledger_checkpoint_mac(key.secret(), stream_id, shard, checkpoint);
        Self {
            start_seq: Some(checkpoint.start_seq),
            head_seq: Some(checkpoint.head_seq),
            head: Some(checkpoint.head.to_vec()),
            newest_at: Some(checkpoint.newest_at),
            mac: Some(mac.to_vec()),
        }
    }

    /// The checkpoint and its MAC, when every column is set and valid.
    #[must_use]
    pub fn checkpoint(&self) -> Option<(ChainCheckpoint, ChainHash)> {
        Some((
            ChainCheckpoint {
                start_seq: self.start_seq?,
                head_seq: self.head_seq?,
                head: self
                    .head
                    .as_deref()
                    .and_then(crate::audit_chain::from_bytes)?,
                newest_at: self.newest_at?,
            },
            self.mac
                .as_deref()
                .and_then(crate::audit_chain::from_bytes)?,
        ))
    }

    /// Whether any chain column is set.
    #[must_use]
    pub const fn any_set(&self) -> bool {
        self.start_seq.is_some()
            || self.head_seq.is_some()
            || self.head.is_some()
            || self.newest_at.is_some()
            || self.mac.is_some()
    }

    /// The checkpoint that one of `keys` signed for `stream_id` on `shard`,
    /// or the finding.
    #[must_use]
    pub fn verified(
        &self,
        keys: &[CallbackSecret],
        stream_id: &LedgerCode,
        shard: i32,
    ) -> (Option<ChainCheckpoint>, Option<ChainFinding>) {
        match self.checkpoint() {
            Some((checkpoint, mac)) => {
                let mut valid = false;
                for key in keys {
                    let expected = ledger_checkpoint_mac(key, stream_id, shard, &checkpoint);
                    valid |= constant_time_eq(&expected, &mac);
                }
                if valid {
                    (Some(checkpoint), None)
                } else {
                    (None, Some(ChainFinding::CheckpointInvalid))
                }
            }
            // A partial checkpoint is an edit, not an absent checkpoint.
            None if self.any_set() => (None, Some(ChainFinding::CheckpointInvalid)),
            None => (None, None),
        }
    }
}

/// Why the claim stamps no new row on this tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LedgerChainRefusal {
    /// The checkpoint is missing, does not verify or lags the cursor. An
    /// operator re-anchors the chain to recover.
    Checkpoint,
    /// Another live cursor of the stream shares this database, so the two
    /// would share the seq space.
    SharedDatabase,
}

/// The point that the claim extends the chain from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LedgerAnchor {
    /// The link to extend, or `None` for a new chain.
    pub head: Option<ChainHash>,
    /// The first chained seq, or `None` for a new chain.
    pub start_seq: Option<i64>,
    /// The newest time of the chain so far, or `None` for a new chain.
    pub newest_at: Option<Timestamp>,
}

/// The anchor of the next stamp, or the refusal.
///
/// Every stamped ledger row is chained, because a table check holds the seq
/// and the two links together. So the claim extends a checkpoint only when
/// `key` accepts its MAC and its head is `last_assigned_seq`. It starts a new
/// chain only when the cursor holds no chain column and assigned no seq.
/// Each other state needs a re-anchor.
///
/// # Errors
///
/// [`LedgerChainRefusal::Checkpoint`] for each refused state.
pub fn ledger_anchor(
    key: &AuditChainKey,
    stream_id: &LedgerCode,
    shard: i32,
    last_assigned_seq: i64,
    cursor: &LedgerCursorChain,
) -> Result<LedgerAnchor, LedgerChainRefusal> {
    if let Some((checkpoint, mac)) = cursor.checkpoint() {
        let mut accepted = false;
        for secret in key.keys() {
            let expected = ledger_checkpoint_mac(secret, stream_id, shard, &checkpoint);
            accepted |= constant_time_eq(&expected, &mac);
        }
        if !accepted || checkpoint.head_seq != last_assigned_seq {
            return Err(LedgerChainRefusal::Checkpoint);
        }
        // An empty re-anchored chain starts like a new one.
        let empty = checkpoint.head_seq < checkpoint.start_seq;
        return Ok(LedgerAnchor {
            head: (!empty).then_some(checkpoint.head),
            start_seq: Some(checkpoint.start_seq),
            newest_at: (!empty).then_some(checkpoint.newest_at),
        });
    }
    if cursor.any_set() || last_assigned_seq != 0 {
        return Err(LedgerChainRefusal::Checkpoint);
    }
    Ok(LedgerAnchor::default())
}

/// The checkpoint of a re-anchor: an empty chain that starts after
/// `last_assigned_seq`.
///
/// The head is the genesis link, one seq before the start. `now` is a safe
/// upper bound of the newest time.
#[must_use]
pub const fn reanchored_checkpoint(last_assigned_seq: i64, now: Timestamp) -> ChainCheckpoint {
    ChainCheckpoint {
        start_seq: last_assigned_seq + 1,
        head_seq: last_assigned_seq,
        head: GENESIS,
        newest_at: now,
    }
}

/// The stamp fold: it gives each entry its seq and its link, in order.
///
/// The claim calls it under the cursor lock, so no other exporter stamps the
/// same seq.
pub struct LedgerChainFold<'a> {
    keyed: Hmac<Sha256>,
    stream_id: &'a LedgerCode,
    shard: i32,
    prev: ChainHash,
    last_seq: i64,
    start_seq: Option<i64>,
    newest_at: Option<Timestamp>,
    stamped: bool,
}

/// The stamp of one row: its seq and its two links.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LedgerLink {
    /// The dense seq.
    pub seq: i64,
    /// The link before the row.
    pub prev: ChainHash,
    /// The link of the row.
    pub hash: ChainHash,
}

impl<'a> LedgerChainFold<'a> {
    /// A fold that continues `anchor` after `last_assigned_seq`, signed with
    /// the active key of `key`.
    #[must_use]
    pub fn new(
        key: &AuditChainKey,
        stream_id: &'a LedgerCode,
        shard: i32,
        last_assigned_seq: i64,
        anchor: LedgerAnchor,
    ) -> Self {
        Self {
            keyed: keyed_mac(key.secret()),
            stream_id,
            shard,
            prev: anchor.head.unwrap_or(GENESIS),
            last_seq: last_assigned_seq,
            start_seq: anchor.start_seq,
            newest_at: anchor.newest_at,
            stamped: false,
        }
    }

    /// Stamp `entry` with the next seq and its link.
    ///
    /// # Errors
    ///
    /// The errors of [`canonical_ledger_entry`]. The fold does not move on
    /// an error, so the next entry takes the same seq.
    pub fn push(&mut self, entry: &WriteLedgerEntry) -> Result<LedgerLink, WriteLedgerError> {
        let seq = self.last_seq + 1;
        let position = LedgerPosition {
            stream_id: self.stream_id,
            shard: self.shard,
            seq,
        };
        let hash = link_with(&self.keyed, &self.prev, position, entry)?;
        let link = LedgerLink {
            seq,
            prev: self.prev,
            hash,
        };
        self.prev = hash;
        self.last_seq = seq;
        self.start_seq.get_or_insert(seq);
        self.newest_at = Some(
            self.newest_at
                .map_or(entry.occurred_at, |n| n.max(entry.occurred_at)),
        );
        self.stamped = true;
        Ok(link)
    }

    /// The highest seq that the fold assigned, or the start value.
    #[must_use]
    pub const fn last_seq(&self) -> i64 {
        self.last_seq
    }

    /// The checkpoint after the last stamp, or `None` when the fold stamped
    /// no entry.
    #[must_use]
    pub fn checkpoint(&self) -> Option<ChainCheckpoint> {
        if !self.stamped {
            return None;
        }
        Some(ChainCheckpoint {
            start_seq: self.start_seq.unwrap_or(self.last_seq),
            head_seq: self.last_seq,
            head: self.prev,
            newest_at: self.newest_at.unwrap_or(Timestamp::UNIX_EPOCH),
        })
    }
}

/// One stored row, as the verifier reads it.
#[derive(Debug, Clone, Copy)]
pub struct LedgerChainRow<'a> {
    /// The export seq.
    pub seq: i64,
    /// The decoded entry, or `None` when the stored row breaks a rule.
    pub entry: Option<&'a WriteLedgerEntry>,
    /// The stored `chain_prev`.
    pub prev: Option<ChainHash>,
    /// The stored `chain_hash`.
    pub hash: Option<ChainHash>,
}

/// An incremental verifier of one ledger stream on one shard. Push rows in
/// seq order.
///
/// It reports the same [`ChainFinding`] values as the audit verifier. A gap
/// is always a finding, because no retention deletes a ledger row.
pub struct LedgerChainVerifier<'a> {
    macs: Vec<Hmac<Sha256>>,
    stream_id: &'a LedgerCode,
    shard: i32,
    report: ChainReport,
    previous: Option<(i64, Option<ChainHash>)>,
    known_head: Option<KnownLink>,
    known_seen: bool,
    successor_seen: bool,
}

impl<'a> LedgerChainVerifier<'a> {
    /// A verifier that accepts a link made with any of `keys`.
    #[must_use]
    pub fn new(keys: &[CallbackSecret], stream_id: &'a LedgerCode, shard: i32) -> Self {
        let mut macs = Vec::with_capacity(keys.len());
        for key in keys {
            macs.push(keyed_mac(key));
        }
        Self {
            macs,
            stream_id,
            shard,
            report: ChainReport::default(),
            previous: None,
            known_head: None,
            known_seen: false,
            successor_seen: false,
        }
    }

    /// Require a link on every row at or after `start_seq`. Rows before it
    /// count as the unchained prefix.
    #[must_use]
    pub const fn with_start_seq(mut self, start_seq: Option<i64>) -> Self {
        self.report.start_seq = start_seq;
        self
    }

    /// Require the chain to reach `known` and to hold it. `known` is the
    /// newest link that a check outside the database saw.
    #[must_use]
    pub const fn with_known_head(mut self, known: Option<KnownLink>) -> Self {
        self.known_head = known;
        self
    }

    /// Check one row against its own link and the row before it.
    pub fn push(&mut self, row: LedgerChainRow<'_>) {
        let seq = row.seq;
        self.check_known(row);
        if self.report.start_seq.is_some_and(|start| seq < start) {
            self.report.unchained_prefix += 1;
            return;
        }
        match self.previous {
            Some((previous, _)) if seq != previous + 1 => {
                self.report.findings.push(ChainFinding::Gap {
                    after_seq: previous,
                    before_seq: seq,
                });
            }
            None => {
                let start = self.report.start_seq.unwrap_or(1);
                if seq > start {
                    self.report.findings.push(ChainFinding::Gap {
                        after_seq: start - 1,
                        before_seq: seq,
                    });
                }
            }
            Some(_) => {}
        }
        let Some(hash) = row.hash else {
            self.report.findings.push(ChainFinding::Unchained { seq });
            self.previous = Some((seq, None));
            return;
        };
        if let Some((previous, Some(previous_hash))) = self.previous
            && seq == previous + 1
            && row.prev != Some(previous_hash)
        {
            self.report
                .findings
                .push(ChainFinding::LinkMismatch { seq });
        }
        if !self.own_link_matches(row, &hash) {
            self.report.findings.push(ChainFinding::Tampered { seq });
        }
        self.report.anchor_seq.get_or_insert(seq);
        self.report.checked += 1;
        self.report.last_seq = Some(seq);
        self.report.last_hash = Some(hash);
        self.previous = Some((seq, Some(hash)));
    }

    /// Record a mismatch with the known head, wherever the row is.
    fn check_known(&mut self, row: LedgerChainRow<'_>) {
        let Some(known) = self.known_head else {
            return;
        };
        let mismatch = if row.seq == known.seq {
            self.known_seen = true;
            row.hash != Some(known.hash)
        } else if row.seq == known.seq + 1 {
            self.successor_seen = true;
            !self.known_seen && row.prev != Some(known.hash)
        } else {
            false
        };
        if mismatch {
            self.report
                .findings
                .push(ChainFinding::KnownLinkMismatch { seq: known.seq });
        }
    }

    /// Whether the stored link of `row` is its link under some key.
    fn own_link_matches(&self, row: LedgerChainRow<'_>, hash: &ChainHash) -> bool {
        let (Some(entry), Some(prev)) = (row.entry, row.prev) else {
            return false;
        };
        let position = LedgerPosition {
            stream_id: self.stream_id,
            shard: self.shard,
            seq: row.seq,
        };
        let mut valid = false;
        for keyed in &self.macs {
            if let Ok(expected) = link_with(keyed, &prev, position, entry) {
                valid |= constant_time_eq(&expected, hash);
            }
        }
        valid
    }

    /// End the verification against the verified `checkpoint` of the cursor.
    ///
    /// The newest chained row must be the checkpoint head.
    #[must_use]
    pub fn finish(mut self, checkpoint: Option<&ChainCheckpoint>) -> ChainReport {
        if let Some(checkpoint) = checkpoint {
            let found = self.report.last_seq.zip(self.report.last_hash);
            let empty_reanchor = found.is_none() && checkpoint.head_seq < checkpoint.start_seq;
            if found != Some((checkpoint.head_seq, checkpoint.head)) && !empty_reanchor {
                self.report.findings.push(ChainFinding::HeadMismatch {
                    expected_seq: checkpoint.head_seq,
                    found_seq: self.report.last_seq,
                });
            }
        }
        let head_seq = checkpoint.map(|c| c.head_seq).or(self.report.last_seq);
        if let Some(known) = self.known_head {
            if head_seq.is_none_or(|head| head < known.seq) {
                self.report.findings.push(ChainFinding::RolledBack {
                    known_seq: known.seq,
                    head_seq,
                });
            } else if !self.known_seen && !self.successor_seen {
                self.report
                    .findings
                    .push(ChainFinding::KnownLinkUnverifiable { seq: known.seq });
            }
        }
        self.report
    }
}

/// Add the findings of the cursor to `report`, as each store does after
/// [`LedgerChainVerifier::finish`].
///
/// - `checkpoint_finding` comes from [`LedgerCursorChain::verified`].
/// - A checkpoint head past `last_assigned_seq` means someone lowered the
///   cursor. A head behind it means a row has a seq and no link.
/// - Chained rows with no checkpoint are a finding too.
pub fn add_cursor_findings(
    report: &mut ChainReport,
    checkpoint: Option<&ChainCheckpoint>,
    checkpoint_finding: Option<ChainFinding>,
    last_assigned_seq: Option<i64>,
    shared_database: bool,
) {
    if shared_database {
        report.findings.insert(0, ChainFinding::SharedDatabase);
    }
    if let (Some(checkpoint), Some(bound)) = (checkpoint, last_assigned_seq) {
        let finding = match checkpoint.head_seq.cmp(&bound) {
            std::cmp::Ordering::Greater => Some(ChainFinding::CursorBehindCheckpoint {
                head_seq: checkpoint.head_seq,
                last_assigned_seq: bound,
            }),
            std::cmp::Ordering::Less => Some(ChainFinding::CheckpointBehindCursor {
                head_seq: checkpoint.head_seq,
                last_assigned_seq: bound,
            }),
            std::cmp::Ordering::Equal => None,
        };
        if let Some(finding) = finding {
            report.findings.insert(0, finding);
        }
    }
    if let Some(finding) = checkpoint_finding {
        report.findings.insert(0, finding);
    } else if checkpoint.is_none() && report.checked > 0 {
        report.findings.insert(0, ChainFinding::CheckpointMissing);
    }
}
