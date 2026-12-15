//! The OCSF shape of an exported ledger record.
//!
//! OCSF 1.10 has no tool-call event class. The `ai_operation` profile adds
//! AI objects to an existing class. So a record is an `API Activity` event
//! (class 6003) with that profile. Class, residue and waiver have no OCSF
//! home. They go in the `harvest_write_ledger` extension object, beside the
//! stream stamp.
//!
//! The extension holds the whole entry and its stamp. Every top-level OCSF
//! field is a projection of them. [`WriteLedgerRecord::check`] rebuilds the
//! projection, so a decoded record whose two halves disagree is refused.

use serde::{Deserialize, Serialize};

use super::WriteLedgerError;
use super::code::LedgerCode;
use super::entry::WriteLedgerEntry;
use crate::audit_chain::ChainHash;

/// The OCSF schema version that the shape follows.
pub const OCSF_VERSION: &str = "1.10.0";

/// The OCSF category `Application Activity`.
pub const OCSF_CATEGORY_APPLICATION_ACTIVITY: u32 = 6;

/// The OCSF class `API Activity`.
pub const OCSF_CLASS_API_ACTIVITY: u32 = 6003;

/// The `API Activity` activity `Other`. A tool step is not a plain create,
/// read, update or delete, so `activity_name` names the step.
pub const OCSF_ACTIVITY_OTHER: u32 = 99;

/// The OCSF profile of AI operations.
pub const OCSF_PROFILE_AI_OPERATION: &str = "ai_operation";

/// The name of the extension object, and its key in the record.
pub const WRITE_LEDGER_EXTENSION: &str = "harvest_write_ledger";

/// The id of the extension in `metadata.extensions`.
///
/// It is a private id that no OCSF registry assigns. A receiver matches the
/// extension by [`WRITE_LEDGER_EXTENSION`], not by this id.
pub const WRITE_LEDGER_EXTENSION_UID: &str = "999";

/// The version of the extension object.
pub const WRITE_LEDGER_EXTENSION_VERSION: &str = "1";

/// The stream id of the write ledger. A receiver dedupes on the stream id,
/// the shard and the seq.
pub const WRITE_LEDGER_STREAM: &str = "harvest_write_ledger";

/// The outcome code of a call that took effect.
pub const OUTCOME_EFFECT: &str = "effect";

/// The outcome code of a call that took no effect.
pub const OUTCOME_NO_EFFECT: &str = "no_effect";

/// The outcome code of a call whose effect nobody knows.
pub const OUTCOME_UNKNOWN: &str = "unknown";

/// The outcome code of a call that waits for the user to connect an account.
pub const OUTCOME_AWAITING_AUTHORIZATION: &str = "awaiting_authorization";

/// The place of one record in its stream, and its chain link.
///
/// The claim stamps it once (record section 5.2). The seq is dense per
/// stream and shard, and starts at 1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct LedgerStamp {
    /// The stream id: [`WRITE_LEDGER_STREAM`], or that id, a colon and the
    /// key name of a `SQLite` fleet tenant file (issue #3074).
    pub stream_id: LedgerCode,
    /// The shard whose database the record was read from. Each SQLite file
    /// is shard 0.
    pub shard: i32,
    /// The dense per-shard sequence. It never repeats and never skips.
    pub seq: i64,
    /// The link before this record, as 64 lowercase hex characters.
    #[serde(with = "hex32")]
    pub chain_prev: ChainHash,
    /// The link of this record, as 64 lowercase hex characters.
    #[serde(with = "hex32")]
    pub chain_hash: ChainHash,
}

impl LedgerStamp {
    /// The stamp of `seq` on `shard` of `stream_id`, with its chain links.
    #[must_use]
    pub const fn new(
        stream_id: LedgerCode,
        shard: i32,
        seq: i64,
        chain_prev: ChainHash,
        chain_hash: ChainHash,
    ) -> Self {
        Self {
            stream_id,
            shard,
            seq,
            chain_prev,
            chain_hash,
        }
    }

    /// Check the shard and the seq.
    const fn check(&self) -> Result<(), WriteLedgerError> {
        if self.shard < 0 {
            return Err(WriteLedgerError::Shard(self.shard));
        }
        if self.seq < 1 {
            return Err(WriteLedgerError::Seq(self.seq));
        }
        Ok(())
    }
}

/// One exported write ledger record, in its OCSF shape.
///
/// **The field set and its JSON shape are a public contract.** A receiver's
/// index mappings depend on them. Each unset field serializes as `null`,
/// never omitted. So schema inference sees one stable object shape.
///
/// The record carries no payload, no plain hash of a value, no `proven_at`
/// and no `canary_id` (R29, issue #3069). Build one with [`Self::new`]. A
/// decoded record must pass [`Self::check`] before any code acts on it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriteLedgerRecord {
    activity_id: u32,
    activity_name: String,
    category_uid: u32,
    category_name: String,
    class_uid: u32,
    class_name: String,
    type_uid: u32,
    type_name: String,
    severity_id: u32,
    severity: String,
    status_id: u32,
    status: String,
    status_code: Option<LedgerCode>,
    time: i64,
    metadata: Metadata,
    actor: Actor,
    api: Api,
    src_endpoint: Option<Endpoint>,
    ai_agent: AiAgent,
    ai_capability: Option<AiCapability>,
    ai_model: Option<AiModel>,
    harvest_write_ledger: Extension,
}

impl WriteLedgerRecord {
    /// The record of `entry` at `stamp`.
    ///
    /// # Errors
    ///
    /// The error of [`WriteLedgerEntry::check`], or
    /// [`WriteLedgerError::Shard`] or [`WriteLedgerError::Seq`] for a stamp
    /// outside its range.
    pub fn new(entry: WriteLedgerEntry, stamp: LedgerStamp) -> Result<Self, WriteLedgerError> {
        entry.check()?;
        stamp.check()?;
        Ok(project(entry, stamp))
    }

    /// Check a decoded record.
    ///
    /// The extension must pass the checks of [`Self::new`]. Each top-level
    /// OCSF field must equal its projection from the extension.
    ///
    /// # Errors
    ///
    /// The error of [`Self::new`], or [`WriteLedgerError::Projection`] when
    /// an OCSF field disagrees with the extension.
    pub fn check(&self) -> Result<(), WriteLedgerError> {
        let ext = &self.harvest_write_ledger;
        let rebuilt = Self::new(ext.entry.clone(), ext.stream.clone())?;
        if rebuilt == *self {
            Ok(())
        } else {
            Err(WriteLedgerError::Projection)
        }
    }

    /// The entry that the record carries.
    #[must_use]
    pub const fn entry(&self) -> &WriteLedgerEntry {
        &self.harvest_write_ledger.entry
    }

    /// The stamp of the record.
    #[must_use]
    pub const fn stamp(&self) -> &LedgerStamp {
        &self.harvest_write_ledger.stream
    }

    /// The entry and the stamp, by value.
    #[must_use]
    pub fn into_parts(self) -> (WriteLedgerEntry, LedgerStamp) {
        let ext = self.harvest_write_ledger;
        (ext.entry, ext.stream)
    }
}

/// The OCSF `metadata` object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    version: String,
    product: Product,
    profiles: Vec<String>,
    extensions: Vec<ExtensionRef>,
    log_name: String,
    uid: String,
    sequence: i64,
    correlation_uid: String,
}

/// The OCSF `product` object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Product {
    name: String,
    vendor_name: String,
}

/// One entry of `metadata.extensions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExtensionRef {
    name: String,
    uid: String,
    version: String,
}

/// The OCSF `actor` object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Actor {
    app_name: String,
}

/// The OCSF `api` object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Api {
    operation: String,
    service: Service,
}

/// The OCSF `service` object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Service {
    name: String,
}

/// The OCSF `src_endpoint` object. The ledger sets none, so it is `null`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {}

/// The `ai_agent` object of the `ai_operation` profile: the agent run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AiAgent {
    uid: String,
}

/// The `ai_capability` object of the `ai_operation` profile: the tool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AiCapability {
    name: String,
    #[serde(rename = "type")]
    kind: String,
}

/// The `ai_model` object of the `ai_operation` profile.
///
/// No event of the step names the model, so the ledger sets none and the
/// field is `null`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AiModel {}

/// The `harvest_write_ledger` extension object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Extension {
    stream: LedgerStamp,
    entry: WriteLedgerEntry,
}

/// The OCSF status id and name of an outcome code.
///
/// A code that this binary does not know maps to `Other`. A step with no
/// outcome, such as a timeout row, maps to `Unknown`.
fn status(outcome: Option<&LedgerCode>) -> (u32, &'static str) {
    match outcome.map(LedgerCode::as_str) {
        Some(OUTCOME_EFFECT) => (1, "Success"),
        Some(OUTCOME_NO_EFFECT) => (2, "Failure"),
        Some(OUTCOME_UNKNOWN) | None => (0, "Unknown"),
        Some(_) => (99, "Other"),
    }
}

/// The OCSF record of `entry` at `stamp`. The caller checked both.
fn project(entry: WriteLedgerEntry, stamp: LedgerStamp) -> WriteLedgerRecord {
    let (status_id, status_name) = status(entry.outcome.as_ref());
    let execution = entry.execution_id.to_string();
    let activity_type = entry.activity_type.as_str().to_owned();
    let operation = entry
        .tool
        .as_ref()
        .map_or_else(|| activity_type.clone(), |tool| tool.as_str().to_owned());
    let capability = entry.tool.as_ref().map(|tool| AiCapability {
        name: tool.as_str().to_owned(),
        kind: "tool".to_owned(),
    });
    WriteLedgerRecord {
        activity_id: OCSF_ACTIVITY_OTHER,
        activity_name: entry.step.as_str().to_owned(),
        category_uid: OCSF_CATEGORY_APPLICATION_ACTIVITY,
        category_name: "Application Activity".to_owned(),
        class_uid: OCSF_CLASS_API_ACTIVITY,
        class_name: "API Activity".to_owned(),
        type_uid: OCSF_CLASS_API_ACTIVITY * 100 + OCSF_ACTIVITY_OTHER,
        type_name: "API Activity: Other".to_owned(),
        severity_id: 1,
        severity: "Informational".to_owned(),
        status_id,
        status: status_name.to_owned(),
        status_code: entry.outcome.clone(),
        time: entry.occurred_at.as_millisecond(),
        metadata: Metadata {
            version: OCSF_VERSION.to_owned(),
            product: Product {
                name: "autumn-harvest".to_owned(),
                vendor_name: "autumn-foundation".to_owned(),
            },
            profiles: vec![OCSF_PROFILE_AI_OPERATION.to_owned()],
            extensions: vec![ExtensionRef {
                name: WRITE_LEDGER_EXTENSION.to_owned(),
                uid: WRITE_LEDGER_EXTENSION_UID.to_owned(),
                version: WRITE_LEDGER_EXTENSION_VERSION.to_owned(),
            }],
            log_name: WRITE_LEDGER_STREAM.to_owned(),
            uid: format!("{}:{}:{}", stamp.stream_id, stamp.shard, stamp.seq),
            sequence: stamp.seq,
            correlation_uid: execution.clone(),
        },
        actor: Actor {
            app_name: "autumn-harvest".to_owned(),
        },
        api: Api {
            operation,
            service: Service {
                name: activity_type,
            },
        },
        src_endpoint: None,
        ai_agent: AiAgent { uid: execution },
        ai_capability: capability,
        ai_model: None,
        harvest_write_ledger: Extension {
            stream: stamp,
            entry,
        },
    }
}

/// Serde of a chain link as 64 lowercase hex characters.
mod hex32 {
    use serde::{Deserialize as _, Deserializer, Serializer};

    use crate::audit_chain::ChainHash;
    use crate::ledger_digest::{decode_hex32, encode_hex32};

    /// Write `hash` as hex.
    pub(super) fn serialize<S: Serializer>(
        hash: &ChainHash,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&encode_hex32(hash))
    }

    /// Read a hash from exactly 64 lowercase hex characters.
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ChainHash, D::Error> {
        let text = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
        decode_hex32(&text).ok_or_else(|| {
            serde::de::Error::custom("a chain link must be 64 lowercase hex characters")
        })
    }
}
