//! The opt-in switch and the staged writes of one attempt (issue #3073).
//!
//! The write ledger is off by default. [`WriteLedgerConfig`] turns it on:
//! `HarvestBuilder::write_ledger` on Postgres, and
//! `SqliteRuntime::set_write_ledger` on `SQLite`. The engine gives the
//! config to each activity context. A write-path activity then stages one
//! entry per resolved step with `ActivityContext::record_write`.
//!
//! The engine writes the staged entries in the transaction that completes
//! the attempt, beside the LLM cost ledger rows. Only there does it load or
//! create the digest key of the run, and only there does it compute a
//! digest. So a key exists only for a run that recorded a value to digest.
//!
//! This module holds the logic that both backends share. A backend only
//! loads and inserts the key row and inserts the entries.
//!
//! A run that does not opt in stages nothing. So it sends no ledger SQL,
//! and its history and its activity results keep the same bytes.

use std::collections::BTreeSet;
use std::sync::Arc;

use super::WriteLedgerError;
use super::code::LedgerCode;
use super::entry::{LedgerStep, WriteLedgerEntry};
use super::row::{MAX_LEDGER_ENTRIES_PER_ATTEMPT, StoredLedgerKey};
use super::{ROLE_TOOL_ARGS, ROLE_TOOL_RESULT};
use crate::ledger_digest::{DigestRole, LedgerKey, LedgerRoot, SealedLedgerKey};
use crate::time::Timestamp;
use crate::types::{ActivityExecId, ExecutionId};

/// The opt-in switch of the write ledger, with the roots that seal its keys.
///
/// The active root seals each new key. An accepted root only unseals a key
/// that an earlier root sealed. A key whose root is in neither list stays
/// sealed, so its run records rows with no digest. Retiring a root therefore
/// shreds every key that it sealed (record section 5.3).
///
/// The config also names the write-path activities. A later timeout or cancel
/// row of the engine matches an activity type against these names.
///
/// `Debug` prints the root ids and the names, never a root.
#[derive(Clone)]
pub struct WriteLedgerConfig {
    root_id: LedgerCode,
    root: Arc<LedgerRoot>,
    accepted: Vec<(LedgerCode, Arc<LedgerRoot>)>,
    write_activities: BTreeSet<String>,
    export: Option<super::export::WriteLedgerExport>,
}

impl WriteLedgerConfig {
    /// A config that seals each new key under `root`, named `root_id`.
    ///
    /// The deployment holds the root outside the database. The store keeps
    /// only `root_id` beside each sealed key.
    #[must_use]
    pub fn new(root_id: LedgerCode, root: LedgerRoot) -> Self {
        Self {
            root_id,
            root: Arc::new(root),
            accepted: Vec::new(),
            write_activities: BTreeSet::new(),
            export: None,
        }
    }

    /// Stream the ledger rows through `export` (issue #3074).
    ///
    /// Without an export the rows stay in the store, and no claim runs.
    #[must_use]
    pub fn with_export(mut self, export: super::export::WriteLedgerExport) -> Self {
        self.export = Some(export);
        self
    }

    /// The export of the stream, if any.
    #[must_use]
    pub const fn export(&self) -> Option<&super::export::WriteLedgerExport> {
        self.export.as_ref()
    }

    /// Also unseal the keys that the earlier root `root_id` sealed.
    ///
    /// A key row is never updated, so a rotation does not seal a key again.
    /// Keep the old root here until the runs that it sealed are gone.
    #[must_use]
    pub fn with_accepted_root(mut self, root_id: LedgerCode, root: LedgerRoot) -> Self {
        self.accepted.push((root_id, Arc::new(root)));
        self
    }

    /// Name `activity_type` as a write-path activity.
    ///
    /// # Errors
    ///
    /// The errors of [`LedgerCode::new`], because a ledger row stores the
    /// name as a code.
    pub fn with_write_activity(mut self, activity_type: &str) -> Result<Self, WriteLedgerError> {
        LedgerCode::new(activity_type)?;
        self.write_activities.insert(activity_type.to_owned());
        Ok(self)
    }

    /// The id of the active root.
    #[must_use]
    pub const fn root_id(&self) -> &LedgerCode {
        &self.root_id
    }

    /// The root named `root_id`: the active root, or an accepted one.
    #[must_use]
    pub fn root_for(&self, root_id: &LedgerCode) -> Option<&LedgerRoot> {
        if *root_id == self.root_id {
            return Some(&self.root);
        }
        for (id, root) in &self.accepted {
            if id == root_id {
                return Some(root);
            }
        }
        None
    }

    /// Whether the config names `activity_type` as a write-path activity.
    ///
    /// The name is reserved for a codes-only row of a terminal timeout or
    /// cancel. No engine path reads it yet, on either backend.
    #[must_use]
    pub fn is_write_activity(&self, activity_type: &str) -> bool {
        self.write_activities.contains(activity_type)
    }

    /// The names of the write-path activities, in order.
    pub fn write_activities(&self) -> impl Iterator<Item = &str> {
        self.write_activities.iter().map(String::as_str)
    }
}

impl std::fmt::Debug for WriteLedgerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let accepted: Vec<&str> = self.accepted.iter().map(|(id, _)| id.as_str()).collect();
        f.debug_struct("WriteLedgerConfig")
            .field("root_id", &self.root_id.as_str())
            .field("accepted", &accepted)
            .field("write_activities", &self.write_activities)
            .field("export", &self.export)
            .finish_non_exhaustive()
    }
}

/// One staged entry, with the values that the engine digests at commit.
///
/// `Debug` prints the value lengths only, never a value.
#[derive(Clone)]
struct StagedWrite {
    entry: WriteLedgerEntry,
    input: Option<Vec<u8>>,
    output: Option<Vec<u8>>,
}

impl std::fmt::Debug for StagedWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedWrite")
            .field("entry", &self.entry)
            .field("input_len", &self.input.as_ref().map(Vec::len))
            .field("output_len", &self.output.as_ref().map(Vec::len))
            .finish()
    }
}

/// The ledger entries that one attempt staged, in order.
///
/// The engine takes them from the context when the attempt completes. A
/// failed attempt drops them, as it drops its LLM calls.
#[derive(Debug, Clone)]
pub struct StagedWrites {
    config: Arc<WriteLedgerConfig>,
    execution: ExecutionId,
    writes: Vec<StagedWrite>,
}

impl StagedWrites {
    /// The config that the attempt ran under.
    #[must_use]
    pub fn config(&self) -> &WriteLedgerConfig {
        &self.config
    }

    /// The run of each staged entry.
    #[must_use]
    pub const fn execution(&self) -> ExecutionId {
        self.execution
    }

    /// The count of staged entries.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.writes.len()
    }

    /// Whether nothing is staged.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    /// Whether a staged entry holds a value to digest.
    ///
    /// Only then does the store load or create the key of the run. So a
    /// compensation run, whose entries hold codes only, creates no key.
    #[must_use]
    pub fn needs_key(&self) -> bool {
        self.writes
            .iter()
            .any(|write| write.input.is_some() || write.output.is_some())
    }

    /// The entries to store, with each digest computed under `key`.
    ///
    /// With no key, each entry keeps no digest. That happens when the key
    /// of the run is destroyed, or when its root is retired.
    #[must_use]
    pub fn into_entries(self, key: Option<&LedgerKey>) -> Vec<WriteLedgerEntry> {
        let mut entries = Vec::with_capacity(self.writes.len());
        for write in self.writes {
            let mut entry = write.entry;
            if let Some(key) = key {
                entry.input_digest = write
                    .input
                    .as_deref()
                    .map(|value| key.digest(ARGS_ROLE, value));
                entry.output_digest = write
                    .output
                    .as_deref()
                    .map(|value| key.digest(RESULT_ROLE, value));
            }
            entries.push(entry);
        }
        entries
    }
}

impl StagedWrites {
    /// The wire form of each staged entry, in order.
    ///
    /// A process that runs an attempt for another process uses it. The
    /// driver of the run holds the digest key, so it stores the entries.
    #[must_use]
    pub fn to_wire(&self) -> Vec<WireStagedWrite> {
        self.writes
            .iter()
            .map(|write| WireStagedWrite {
                // The entry is plain JSON on the wire, see `WireStagedWrite`.
                entry: serde_json::to_value(&write.entry).unwrap_or(serde_json::Value::Null),
                input: write.input.as_deref().map(wire_value),
                output: write.output.as_deref().map(wire_value),
            })
            .collect()
    }

    /// The staged entries of `writes`, checked against `attempt`.
    ///
    /// The driver of a run calls it for an attempt that another process
    /// ran. Each entry passes the check of a local stage, so an entry never
    /// lands under another run or another attempt. Returns `None` when
    /// `writes` is empty.
    ///
    /// # Errors
    ///
    /// The errors of a local stage. [`WriteLedgerError::Row`] for a value
    /// that is not base64 text, or for an entry that does not parse.
    pub fn from_wire(
        config: Arc<WriteLedgerConfig>,
        attempt: AttemptIdentity<'_>,
        writes: &[WireStagedWrite],
    ) -> Result<Option<Self>, WriteLedgerError> {
        if writes.len() > MAX_LEDGER_ENTRIES_PER_ATTEMPT {
            return Err(WriteLedgerError::Row("entries_per_attempt"));
        }
        let mut staged = Vec::with_capacity(writes.len());
        for write in writes {
            let entry = wire_entry(&write.entry)?;
            let input = write.input.as_ref().map(plain_value).transpose()?;
            let output = write.output.as_ref().map(plain_value).transpose()?;
            check_staged(attempt, &entry, input.is_some() || output.is_some())?;
            staged.push(StagedWrite {
                entry,
                input,
                output,
            });
        }
        if staged.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            config,
            execution: attempt.execution,
            writes: staged,
        }))
    }
}

/// One staged entry in the form that crosses a process boundary.
///
/// Each value is base64 text in a JSON string. So the payload codec of the
/// wire can seal it as it seals each other payload. `Debug` prints whether
/// a value is there, never the value.
///
/// The entry is plain JSON, not a [`WriteLedgerEntry`]. That type refuses an
/// unknown field, and a later build can add one. So a peer of an older
/// build still reads the result or the verdict that carries the entry. Only
/// [`StagedWrites::from_wire`] parses the entry, and it refuses the entries
/// of an attempt when one does not parse.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WireStagedWrite {
    /// The staged entry as JSON. It holds no digest.
    pub entry: serde_json::Value,
    /// The tool input to digest, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<serde_json::Value>,
    /// The tool result to digest, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<serde_json::Value>,
}

impl WireStagedWrite {
    /// The input and the output value, for a codec to seal or open.
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut serde_json::Value> {
        self.input.iter_mut().chain(self.output.iter_mut())
    }
}

impl std::fmt::Debug for WireStagedWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WireStagedWrite")
            .field("entry", &self.entry)
            .field("has_input", &self.input.is_some())
            .field("has_output", &self.output.is_some())
            .finish()
    }
}

/// The wire form of the value `bytes`.
fn wire_value(bytes: &[u8]) -> serde_json::Value {
    use base64::Engine as _;
    serde_json::Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
}

/// The staged entry of the wire JSON `entry`. An entry of a later build
/// with a field that this build does not know is
/// [`WriteLedgerError::Row`].
fn wire_entry(entry: &serde_json::Value) -> Result<WriteLedgerEntry, WriteLedgerError> {
    <WriteLedgerEntry as serde::Deserialize>::deserialize(entry)
        .map_err(|_| WriteLedgerError::Row("wire_entry"))
}

/// Undo [`wire_value`].
fn plain_value(value: &serde_json::Value) -> Result<Vec<u8>, WriteLedgerError> {
    use base64::Engine as _;
    value
        .as_str()
        .and_then(|text| base64::engine::general_purpose::STANDARD.decode(text).ok())
        .ok_or(WriteLedgerError::Row("wire_value"))
}

/// The digest role of a tool input. The compiler checks the name.
const ARGS_ROLE: DigestRole<'static> = DigestRole::from_static(ROLE_TOOL_ARGS);

/// The digest role of a tool result. The compiler checks the name.
const RESULT_ROLE: DigestRole<'static> = DigestRole::from_static(ROLE_TOOL_RESULT);

/// What a store does with the digest key of a run before it inserts.
#[derive(Debug)]
pub enum LedgerKeyPlan {
    /// Use the stored key, unsealed.
    Use(LedgerKey),
    /// Store this new key, then use it. The store keeps only `sealed`.
    Create {
        /// The new key.
        key: LedgerKey,
        /// The id of the root that sealed it.
        root_id: LedgerCode,
        /// The key, sealed under that root.
        sealed: SealedLedgerKey,
    },
    /// Store the entries with no digest.
    NoDigest(NoDigest),
}

/// Why a run records rows with no digest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum NoDigest {
    /// Erasure destroyed the key, and a destroyed key never comes back.
    Destroyed,
    /// The root that sealed the key is neither active nor accepted.
    RetiredRoot,
}

/// The key plan of `execution`, from its stored key row.
///
/// A run with no key row gets a new random key from the OS RNG, sealed
/// under the active root. A store that loses the insert race reads the row
/// again and plans once more.
#[must_use]
pub fn plan_key(
    config: &WriteLedgerConfig,
    execution: ExecutionId,
    stored: Option<StoredLedgerKey>,
) -> LedgerKeyPlan {
    match stored {
        None => {
            let key = LedgerKey::generate();
            let sealed = key.seal(&config.root, execution);
            LedgerKeyPlan::Create {
                key,
                root_id: config.root_id.clone(),
                sealed,
            }
        }
        Some(StoredLedgerKey::Destroyed) => LedgerKeyPlan::NoDigest(NoDigest::Destroyed),
        Some(StoredLedgerKey::Live { root_id, sealed }) => config.root_for(&root_id).map_or_else(
            || LedgerKeyPlan::NoDigest(NoDigest::RetiredRoot),
            |root| LedgerKeyPlan::Use(sealed.unseal(root, execution)),
        ),
    }
}

/// The staging slot of one activity context.
///
/// It holds the config when the switch is on. With no config it stages
/// nothing, so a run that does not opt in writes no row.
#[derive(Debug, Default)]
pub struct WriteLedgerSlot {
    config: Option<Arc<WriteLedgerConfig>>,
    writes: std::sync::Mutex<Vec<StagedWrite>>,
}

/// The identity of the attempt that owns a slot. Each staged entry must
/// name it.
#[derive(Debug, Clone, Copy)]
pub struct AttemptIdentity<'a> {
    pub(crate) execution: ExecutionId,
    pub(crate) activity_id: ActivityExecId,
    pub(crate) activity_type: &'a str,
    pub(crate) attempt: u32,
}

impl<'a> AttemptIdentity<'a> {
    /// The attempt `attempt`, from 1, of the activity `activity_id` of type
    /// `activity_type` in the run `execution`.
    #[must_use]
    pub const fn new(
        execution: ExecutionId,
        activity_id: ActivityExecId,
        activity_type: &'a str,
        attempt: u32,
    ) -> Self {
        Self {
            execution,
            activity_id,
            activity_type,
            attempt,
        }
    }
}

impl WriteLedgerSlot {
    /// A slot that stages entries under `config`, or never with `None`.
    pub(crate) const fn new(config: Option<Arc<WriteLedgerConfig>>) -> Self {
        Self {
            config,
            writes: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<StagedWrite>> {
        self.writes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether the switch is on for this attempt.
    pub(crate) const fn enabled(&self) -> bool {
        self.config.is_some()
    }

    /// A new entry of `step` for the attempt, or `None` when the switch is
    /// off or the activity type is not a valid code.
    pub(crate) fn entry(
        &self,
        attempt: AttemptIdentity<'_>,
        step: LedgerStep,
    ) -> Option<WriteLedgerEntry> {
        self.config.as_ref()?;
        let activity_type = LedgerCode::new(attempt.activity_type).ok()?;
        Some(WriteLedgerEntry::new(
            attempt.execution,
            attempt.activity_id,
            activity_type,
            attempt.attempt,
            step,
            Timestamp::now(),
        ))
    }

    /// Check `entry` against the attempt, then stage it with its values.
    ///
    /// The switch off stages nothing and returns `Ok`.
    pub(crate) fn record(
        &self,
        attempt: AttemptIdentity<'_>,
        entry: WriteLedgerEntry,
        input: Option<&[u8]>,
        output: Option<&[u8]>,
    ) -> Result<(), WriteLedgerError> {
        if self.config.is_none() {
            return Ok(());
        }
        check_staged(attempt, &entry, input.is_some() || output.is_some())?;
        let mut writes = self.lock();
        if writes.len() >= MAX_LEDGER_ENTRIES_PER_ATTEMPT {
            return Err(WriteLedgerError::Row("entries_per_attempt"));
        }
        writes.push(StagedWrite {
            entry,
            input: input.map(<[u8]>::to_vec),
            output: output.map(<[u8]>::to_vec),
        });
        drop(writes);
        Ok(())
    }

    /// Take the staged entries and empty the slot.
    ///
    /// Returns `None` when the switch is off or nothing is staged.
    pub(crate) fn take(&self, execution: ExecutionId) -> Option<StagedWrites> {
        let config = self.config.clone()?;
        let writes = std::mem::take(&mut *self.lock());
        if writes.is_empty() {
            return None;
        }
        Some(StagedWrites {
            config,
            execution,
            writes,
        })
    }
}

#[cfg(feature = "db")]
impl WriteLedgerSlot {
    /// A copy of the staged entries, with the slot kept as it is.
    ///
    /// A transactional activity stores the copy in its own transaction. A
    /// rollback then leaves the slot whole.
    pub(crate) fn snapshot(&self, execution: ExecutionId) -> Option<StagedWrites> {
        let config = self.config.clone()?;
        let writes = self.lock().clone();
        if writes.is_empty() {
            return None;
        }
        Some(StagedWrites {
            config,
            execution,
            writes,
        })
    }

    /// Drop the first `count` staged entries, after a commit stored them.
    pub(crate) fn remove_first(&self, count: usize) {
        let mut writes = self.lock();
        let count = count.min(writes.len());
        writes.drain(..count);
    }
}

/// Check one entry against the attempt that stages it.
///
/// A client value must pass this check before the engine acts on it. Each
/// identity field must name the staging attempt, so an entry never lands
/// under another run. The engine computes each digest, so a staged entry
/// holds none. Only a call step may carry a value to digest.
fn check_staged(
    attempt: AttemptIdentity<'_>,
    entry: &WriteLedgerEntry,
    has_values: bool,
) -> Result<(), WriteLedgerError> {
    if entry.execution_id != attempt.execution {
        return Err(WriteLedgerError::Row("execution_id"));
    }
    if entry.activity_id != attempt.activity_id {
        return Err(WriteLedgerError::Row("activity_id"));
    }
    if entry.activity_type.as_str() != attempt.activity_type {
        return Err(WriteLedgerError::Row("activity_type"));
    }
    if entry.attempt != attempt.attempt {
        return Err(WriteLedgerError::Row("attempt"));
    }
    if entry.input_digest.is_some() || entry.output_digest.is_some() {
        return Err(WriteLedgerError::Row("digest_by_engine"));
    }
    if has_values && !entry.step.carries_digests() {
        return Err(WriteLedgerError::DigestOnCodeOnlyStep);
    }
    entry.check()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::ActivityContext;

    fn code(text: &str) -> LedgerCode {
        LedgerCode::new(text).expect("a code")
    }

    fn config() -> WriteLedgerConfig {
        WriteLedgerConfig::new(code("root-1"), LedgerRoot::generate())
    }

    fn ctx_on() -> ActivityContext {
        ActivityContext::new_test().with_write_ledger(Some(Arc::new(config())))
    }

    #[test]
    fn the_switch_off_stages_nothing() {
        let ctx = ActivityContext::new_test();
        assert!(!ctx.write_ledger_enabled());
        assert!(ctx.write_ledger_entry(LedgerStep::Call).is_none());
        let entry = WriteLedgerEntry::new(
            ctx.execution_id(),
            ctx.activity_id(),
            code("test_activity"),
            1,
            LedgerStep::Call,
            Timestamp::now(),
        );
        ctx.record_write(entry, Some(b"x"), None)
            .expect("the switch off accepts and drops");
        assert!(ctx.take_staged_writes().is_none());
    }

    #[test]
    fn an_entry_of_the_attempt_stages_and_takes_once() {
        let ctx = ctx_on();
        let entry = ctx.write_ledger_entry(LedgerStep::Call).expect("on");
        assert_eq!(entry.execution_id, ctx.execution_id());
        assert_eq!(entry.activity_id, ctx.activity_id());
        assert_eq!(entry.activity_type.as_str(), "test_activity");
        assert_eq!(entry.attempt, 1);
        ctx.record_write(entry, Some(b"args"), Some(b"result"))
            .expect("stage");
        let staged = ctx.take_staged_writes().expect("one entry");
        assert_eq!(staged.len(), 1);
        assert!(staged.needs_key());
        assert!(ctx.take_staged_writes().is_none(), "the take empties it");
    }

    #[test]
    fn record_refuses_an_entry_of_another_attempt() {
        let ctx = ctx_on();
        let base = ctx.write_ledger_entry(LedgerStep::Call).expect("on");

        let mut other_run = base.clone();
        other_run.execution_id = ExecutionId::new();
        let mut other_activity = base.clone();
        other_activity.activity_id = ActivityExecId::new();
        let mut other_type = base.clone();
        other_type.activity_type = code("another_activity");
        let mut other_attempt = base.clone();
        other_attempt.attempt = 2;
        let mut digested = base;
        let key = LedgerKey::generate();
        digested.input_digest = Some(key.digest(ARGS_ROLE, b"x"));
        for (entry, rule) in [
            (other_run, "execution_id"),
            (other_activity, "activity_id"),
            (other_type, "activity_type"),
            (other_attempt, "attempt"),
            (digested, "digest_by_engine"),
        ] {
            assert_eq!(
                ctx.record_write(entry, None, None),
                Err(WriteLedgerError::Row(rule))
            );
        }
        let compensation = ctx
            .write_ledger_entry(LedgerStep::Compensation)
            .expect("on");
        assert_eq!(
            ctx.record_write(compensation, Some(b"x"), None),
            Err(WriteLedgerError::DigestOnCodeOnlyStep),
            "a code-only step passes no value"
        );
        assert!(
            ctx.take_staged_writes().is_none(),
            "a refusal stages nothing"
        );
    }

    #[test]
    fn the_slot_fails_closed_past_the_cap() {
        let ctx = ctx_on();
        for _ in 0..MAX_LEDGER_ENTRIES_PER_ATTEMPT {
            let entry = ctx.write_ledger_entry(LedgerStep::Call).expect("on");
            ctx.record_write(entry, None, None).expect("under the cap");
        }
        let entry = ctx.write_ledger_entry(LedgerStep::Call).expect("on");
        assert_eq!(
            ctx.record_write(entry, None, None),
            Err(WriteLedgerError::Row("entries_per_attempt"))
        );
        let staged = ctx.take_staged_writes().expect("staged");
        assert_eq!(staged.len(), MAX_LEDGER_ENTRIES_PER_ATTEMPT);
        assert!(!staged.needs_key(), "no entry holds a value");
    }

    #[test]
    fn into_entries_digests_each_value_under_the_key() {
        let ctx = ctx_on();
        let call = ctx.write_ledger_entry(LedgerStep::Call).expect("on");
        ctx.record_write(call, Some(b"args"), Some(b"result"))
            .expect("stage");
        let compensation = ctx
            .write_ledger_entry(LedgerStep::Compensation)
            .expect("on");
        ctx.record_write(compensation, None, None).expect("stage");
        let staged = ctx.take_staged_writes().expect("staged");
        let key = LedgerKey::generate();
        let entries = staged.clone().into_entries(Some(&key));
        let input = entries[0].input_digest.as_ref().expect("a digest");
        let output = entries[0].output_digest.as_ref().expect("a digest");
        assert!(key.matches(ARGS_ROLE, b"args", input));
        assert!(key.matches(RESULT_ROLE, b"result", output));
        assert!(entries[1].input_digest.is_none());
        let plain = staged.into_entries(None);
        assert!(plain[0].input_digest.is_none(), "no key, no digest");
    }

    #[test]
    fn plan_key_creates_uses_and_skips() {
        let config = config();
        let execution = ExecutionId::new();
        let LedgerKeyPlan::Create {
            key,
            root_id,
            sealed,
        } = plan_key(&config, execution, None)
        else {
            panic!("a run with no key row gets a new key");
        };
        assert_eq!(root_id.as_str(), "root-1");
        let stored = StoredLedgerKey::Live { root_id, sealed };
        let LedgerKeyPlan::Use(again) = plan_key(&config, execution, Some(stored)) else {
            panic!("a live key under the active root is used");
        };
        let digest = key.digest(ARGS_ROLE, b"v");
        assert!(
            again.matches(ARGS_ROLE, b"v", &digest),
            "the seal round-trips"
        );

        assert!(matches!(
            plan_key(&config, execution, Some(StoredLedgerKey::Destroyed)),
            LedgerKeyPlan::NoDigest(NoDigest::Destroyed)
        ));
        let retired = StoredLedgerKey::Live {
            root_id: code("root-0"),
            sealed,
        };
        assert!(matches!(
            plan_key(&config, execution, Some(retired)),
            LedgerKeyPlan::NoDigest(NoDigest::RetiredRoot)
        ));
    }

    #[test]
    fn an_accepted_root_unseals_an_older_key() {
        let old_root = LedgerRoot::generate();
        let execution = ExecutionId::new();
        let key = LedgerKey::generate();
        let sealed = key.seal(&old_root, execution);
        let config = config().with_accepted_root(code("root-0"), old_root);
        let stored = StoredLedgerKey::Live {
            root_id: code("root-0"),
            sealed,
        };
        let LedgerKeyPlan::Use(again) = plan_key(&config, execution, Some(stored)) else {
            panic!("an accepted root unseals its key");
        };
        let digest = key.digest(ARGS_ROLE, b"v");
        assert!(again.matches(ARGS_ROLE, b"v", &digest));
    }

    #[test]
    fn the_config_names_its_write_activities_and_hides_its_roots() {
        let config = config()
            .with_write_activity("agent_tool_call")
            .expect("a code");
        assert!(config.is_write_activity("agent_tool_call"));
        assert!(!config.is_write_activity("agent_model_turn"));
        assert!(config.clone().with_write_activity("Not A Code").is_err());
        let text = format!("{config:?}");
        assert!(text.contains("root-1"), "{text}");
        assert!(!text.contains("Zeroizing"), "{text}");
        assert!(text.contains("agent_tool_call"), "{text}");
    }

    #[test]
    fn the_wire_form_round_trips_and_keeps_the_values() {
        let ctx = ctx_on();
        let entry = ctx.write_ledger_entry(LedgerStep::Call).expect("on");
        ctx.record_write(entry, Some(b"args"), Some(b"result"))
            .expect("stage");
        let staged = ctx.take_staged_writes().expect("one entry");
        let wire = staged.to_wire();
        let text = serde_json::to_string(&wire).expect("encode");
        let parsed: Vec<WireStagedWrite> = serde_json::from_str(&text).expect("decode");
        assert_eq!(parsed, wire);
        assert!(
            !format!("{parsed:?}").contains("YXJncw"),
            "Debug hides a value"
        );
        let attempt =
            AttemptIdentity::new(ctx.execution_id(), ctx.activity_id(), "test_activity", 1);
        let again = StagedWrites::from_wire(Arc::new(config()), attempt, &parsed)
            .expect("the same attempt")
            .expect("one entry");
        assert_eq!(again.len(), 1);
        assert_eq!(again.execution(), ctx.execution_id());
        let key = LedgerKey::generate();
        let stored = again.into_entries(Some(&key));
        let digest = stored[0].input_digest.as_ref().expect("an input digest");
        assert!(key.matches(ARGS_ROLE, b"args", digest));
        assert!(
            StagedWrites::from_wire(Arc::new(config()), attempt, &[])
                .expect("empty")
                .is_none()
        );
    }

    #[test]
    fn the_wire_form_refuses_another_attempt_and_a_bad_value() {
        let ctx = ctx_on();
        let entry = ctx.write_ledger_entry(LedgerStep::Call).expect("on");
        ctx.record_write(entry, Some(b"args"), None).expect("stage");
        let wire = ctx.take_staged_writes().expect("one entry").to_wire();
        let other = AttemptIdentity::new(ctx.execution_id(), ctx.activity_id(), "test_activity", 2);
        assert!(matches!(
            StagedWrites::from_wire(Arc::new(config()), other, &wire),
            Err(WriteLedgerError::Row("attempt"))
        ));
        let mut damaged = wire;
        damaged[0].input = Some(serde_json::json!(7));
        let same = AttemptIdentity::new(ctx.execution_id(), ctx.activity_id(), "test_activity", 1);
        assert!(matches!(
            StagedWrites::from_wire(Arc::new(config()), same, &damaged),
            Err(WriteLedgerError::Row("wire_value"))
        ));
    }

    /// An entry of a later build with a field that this build does not
    /// know still parses as a wire entry. Only its stage is refused.
    #[test]
    fn a_wire_entry_with_a_later_field_parses_and_its_stage_is_refused() {
        let ctx = ctx_on();
        let entry = ctx.write_ledger_entry(LedgerStep::Call).expect("on");
        ctx.record_write(entry, Some(b"args"), None).expect("stage");
        let wire = ctx.take_staged_writes().expect("one entry").to_wire();
        let mut text = serde_json::to_value(&wire).expect("encode");
        text[0]["entry"]["added_by_a_later_build"] = serde_json::json!(true);
        let parsed: Vec<WireStagedWrite> = serde_json::from_value(text).expect("decode");
        let same = AttemptIdentity::new(ctx.execution_id(), ctx.activity_id(), "test_activity", 1);
        assert!(matches!(
            StagedWrites::from_wire(Arc::new(config()), same, &parsed),
            Err(WriteLedgerError::Row("wire_entry"))
        ));
    }
}
