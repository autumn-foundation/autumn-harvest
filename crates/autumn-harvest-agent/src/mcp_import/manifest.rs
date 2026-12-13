//! The operator manifest of imported MCP tools (issue #3054).
//!
//! Section 5.1 of `docs/design/DESIGN-2972-4-mcp.md` holds the rules. An
//! entry is the only thing that lowers an imported tool below
//! `(External, Irreversible)`. A server hint never does.
//!
//! The config types ([`ManifestConfig`], [`EntryConfig`] and
//! [`InverseConfig`]) are what an operator writes. [`Manifest::load`] checks
//! each one and gives the checked types ([`Manifest`], [`Entry`] and
//! [`InverseEntry`]). Code outside this module cannot build a checked type
//! any other way, so every entry in use passed the checks.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::canonical::{canonical_json, definition_digest, digest_of, is_digest};
use crate::reversibility::Reversibility;
use crate::tool::ToolEffect;

/// The roots of a source that name text that the model wrote.
///
/// A target param never maps from one. The model can write any id, so a
/// target from its text can aim the inverse at any object (R28). Load
/// refuses each of these roots with [`Refusal::ModelText`], and every other
/// unknown root with [`Refusal::UnknownSource`].
pub const MODEL_TEXT_ROOTS: [&str; 11] = [
    "text",
    "content",
    "message",
    "messages",
    "model",
    "reasoning",
    "thinking",
    "assistant",
    "response",
    "output",
    "transcript",
];

/// The root of a source that reads the forward arguments.
const ARGS_ROOT: &str = "args";

/// The root of a source that reads the forward effect key.
const KEY_ROOT: &str = "key";

/// The root of a source that reads the structured result of the forward.
const RESULT_ROOT: &str = "result";

/// The operator config of a manifest: a flat list of entries.
///
/// It refuses an unknown key, so a typo never becomes a grant.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ManifestConfig {
    /// The entries. Each `(server, tool)` pair has at most one.
    #[serde(default)]
    pub entries: Vec<EntryConfig>,
}

impl ManifestConfig {
    /// A config that holds `entries`.
    #[must_use]
    pub const fn new(entries: Vec<EntryConfig>) -> Self {
        Self { entries }
    }
}

/// The operator config of one entry, keyed `(server, tool)`.
///
/// It holds the overrides of section 5.1 of the phase 4 record. Each flag
/// defaults to `false` and each param to `None`, which is what an imported
/// tool with no entry gets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
#[allow(
    clippy::struct_excessive_bools,
    reason = "each flag is one operator override of section 5.1, read on its own"
)]
pub struct EntryConfig {
    /// The name of the MCP server, as the operator registered it.
    pub server: String,
    /// The name of the tool on the server.
    pub tool: String,
    /// The digest of the canonical forward definition, as
    /// [`definition_digest`] gives it.
    pub forward_digest: String,
    /// The scope that the operator grants.
    pub scope: ToolEffect,
    /// The class that the operator grants. Load refuses `Clean` and
    /// `Unknown`.
    pub class: Reversibility,
    /// Whether a repeat of the call with the same arguments has no effect
    /// beyond the first call.
    #[serde(default)]
    pub idempotent: bool,
    /// Whether the tool can tell, by its key, whether a call landed.
    #[serde(default)]
    pub reconciles: bool,
    /// Whether the call may run again after a failure. The entry is a
    /// trusted basis for R.
    #[serde(default)]
    pub retriable: bool,
    /// Whether a refusal of the server means that nothing happened. With
    /// `false`, an imported `Refused` is `Unknown`.
    #[serde(default)]
    pub trusts_refusal: bool,
    /// The param of the forward that carries the effect key. The harness
    /// fills it and refuses a model value for it.
    #[serde(default)]
    pub key_param: Option<String>,
    /// The param of the forward that carries the precondition. The harness
    /// fills it and refuses a model value for it.
    #[serde(default)]
    pub precondition_param: Option<String>,
    /// The inverse of the call, if the server has one.
    #[serde(default)]
    pub inverse: Option<InverseConfig>,
    /// The read that captures the prior state of the target before the
    /// forward runs (issue #3063). It proves an inverse whose targets come
    /// from `$.args` or `$.key`.
    #[serde(default)]
    pub classify: Option<ClassifyConfig>,
}

impl EntryConfig {
    /// An entry with every flag `false`, no params and no inverse.
    #[must_use]
    pub fn new(
        server: impl Into<String>,
        tool: impl Into<String>,
        forward_digest: impl Into<String>,
        scope: ToolEffect,
        class: Reversibility,
    ) -> Self {
        Self {
            server: server.into(),
            tool: tool.into(),
            forward_digest: forward_digest.into(),
            scope,
            class,
            idempotent: false,
            reconciles: false,
            retriable: false,
            trusts_refusal: false,
            key_param: None,
            precondition_param: None,
            inverse: None,
            classify: None,
        }
    }
}

/// The operator config of an inverse: a tool of the same server, and the
/// source of each of its params.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct InverseConfig {
    /// The name of the inverse tool on the server of the forward.
    pub tool: String,
    /// The digest of the canonical inverse definition.
    pub inverse_digest: String,
    /// The scope of the inverse. It may not exceed the forward scope.
    pub scope: ToolEffect,
    /// Whether a `$.result` target binds only after a readback by the
    /// forward key confirmed it.
    #[serde(default)]
    pub requires_key_readback: bool,
    /// Each param of the inverse call and its source, such as
    /// `"$.args.user"`. The inverse call sends these params only.
    pub target_params: BTreeMap<String, Value>,
    /// The read by the forward key that confirms each `$.result` target
    /// before the inverse runs (issue #3063).
    #[serde(default)]
    pub readback: Option<ReadbackConfig>,
}

impl InverseConfig {
    /// An inverse with no readback.
    #[must_use]
    pub fn new(
        tool: impl Into<String>,
        inverse_digest: impl Into<String>,
        scope: ToolEffect,
        target_params: BTreeMap<String, Value>,
    ) -> Self {
        Self {
            tool: tool.into(),
            inverse_digest: inverse_digest.into(),
            scope,
            requires_key_readback: false,
            target_params,
            readback: None,
        }
    }
}

/// The operator config of a classify read (issue #3063).
///
/// The adapter calls the read on the server of the forward, before the
/// forward runs. The read tells whether the target already holds the effect
/// of the forward. A forward of such a target is a no-op, so it does not
/// compensate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ClassifyConfig {
    /// The name of the read tool on the server of the forward.
    pub tool: String,
    /// The digest of the canonical read definition.
    pub read_digest: String,
    /// Each param of the read and its source. A source is `$.args.<ptr>`
    /// or `$.key`, because the read runs before the forward.
    pub params: BTreeMap<String, Value>,
    /// The pointer into the structured result of the read. It reads `true`
    /// when the target already holds the effect, and `false` when it does
    /// not.
    pub present: String,
}

impl ClassifyConfig {
    /// A classify read of `tool` with `params`, whose result holds the
    /// answer at `present`.
    #[must_use]
    pub fn new(
        tool: impl Into<String>,
        read_digest: impl Into<String>,
        params: BTreeMap<String, Value>,
        present: impl Into<String>,
    ) -> Self {
        Self {
            tool: tool.into(),
            read_digest: read_digest.into(),
            params,
            present: present.into(),
        }
    }
}

/// The operator config of a key readback (issue #3063).
///
/// The adapter calls the read on the server of the forward, at
/// compensation, before the inverse. The read finds the effect that the
/// forward key made. Each `$.result` target binds only when the read gives
/// the same value at the same pointer of its structured result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ReadbackConfig {
    /// The name of the read tool on the server of the forward.
    pub tool: String,
    /// The digest of the canonical read definition.
    pub read_digest: String,
    /// Each param of the read and its source. At least one source is
    /// `$.key`. An `$.args` source must also be the source of a target
    /// param, so the token carries its value.
    pub params: BTreeMap<String, Value>,
}

impl ReadbackConfig {
    /// A key readback of `tool` with `params`.
    #[must_use]
    pub fn new(
        tool: impl Into<String>,
        read_digest: impl Into<String>,
        params: BTreeMap<String, Value>,
    ) -> Self {
        Self {
            tool: tool.into(),
            read_digest: read_digest.into(),
            params,
        }
    }
}

/// Why load refused a manifest.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ManifestError {
    /// The config is not valid JSON of the manifest shape. An unknown key
    /// is refused here.
    #[error("the MCP manifest does not parse: {0}")]
    Parse(#[from] serde_json::Error),
    /// Two entries name one `(server, tool)` pair.
    #[error("the MCP manifest has two entries for ({server}, {tool})")]
    Duplicate {
        /// The server of the pair.
        server: String,
        /// The tool of the pair.
        tool: String,
    },
    /// Load refused one entry.
    #[error("the MCP manifest entry ({server}, {tool}) is refused: {refusal}")]
    Refused {
        /// The server of the entry.
        server: String,
        /// The tool of the entry.
        tool: String,
        /// Why load refused it.
        refusal: Refusal,
    },
}

/// Why load refused one entry.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Refusal {
    /// A server, tool or param name is empty.
    #[error("a name is empty")]
    EmptyName,
    /// A digest is not `sha256:` and 64 lowercase hex digits.
    #[error("the digest {value} is not sha256 and 64 lowercase hex digits")]
    BadDigest {
        /// The refused text.
        value: String,
    },
    /// The entry grants `Clean`. The server is untrusted, so MCP is
    /// `Residue` at best (O25).
    #[error("an imported tool is never clean")]
    CleanGrant,
    /// The class is a value that this binary does not know.
    #[error("the class is unknown")]
    UnknownClass,
    /// A target param maps from a constant, which can name any object.
    #[error("the target param {param} maps from a constant")]
    Constant {
        /// The param.
        param: String,
    },
    /// A target param maps from text that the model wrote.
    #[error("the target param {param} maps from model text")]
    ModelText {
        /// The param.
        param: String,
    },
    /// A target param names a root other than `$.args`, `$.key` and
    /// `$.result`.
    #[error("the target param {param} maps from an unknown source")]
    UnknownSource {
        /// The param.
        param: String,
    },
    /// A target param has no source, so the model would fill it.
    #[error("the target param {param} has no source")]
    FreeParam {
        /// The param.
        param: String,
    },
    /// A source has no pointer where it needs one, has one where it needs
    /// none, or its pointer is not well formed.
    #[error("the source of the target param {param} has a bad pointer")]
    BadPointer {
        /// The param.
        param: String,
    },
    /// A target param maps from `$.result` with no key readback, or with a
    /// readback but no forward key to read back by (R28).
    #[error("the target param {param} maps from an unconfirmed result")]
    UnconfirmedResult {
        /// The param.
        param: String,
    },
    /// A target param maps from `$.key`, but the forward sends no key.
    #[error("the target param {param} maps from a key that the forward never sends")]
    KeyNotSent {
        /// The param.
        param: String,
    },
    /// The inverse has a wider scope than the forward.
    #[error("the inverse scope {inverse:?} is wider than the forward scope {forward:?}")]
    WiderInverse {
        /// The forward scope.
        forward: ToolEffect,
        /// The inverse scope.
        inverse: ToolEffect,
    },
    /// The inverse names no target param.
    #[error("the inverse names no target param")]
    NoTargetParams,
    /// The key param and the precondition param are one param.
    #[error("the param {param} is both the key param and the precondition param")]
    SameParam {
        /// The param.
        param: String,
    },
    /// The inverse calls the forward tool but pins another digest for it.
    #[error("the inverse calls the forward tool with another digest")]
    InverseDigestConflict,
    /// A read names the forward tool or the inverse tool, which write
    /// (issue #3063).
    #[error("the read {tool} is the forward or the inverse tool")]
    ReadIsWrite {
        /// The read tool.
        tool: String,
    },
    /// A read param maps from `$.result` (issue #3063). A classify read
    /// runs before the forward. A readback confirms the result, so it never
    /// reads it.
    #[error("the read param {param} maps from the result")]
    ReadFromResult {
        /// The param.
        param: String,
    },
    /// A classify read names no param, so it cannot name the target.
    #[error("the classify read names no param")]
    NoReadParams,
    /// No param of a readback maps from `$.key`, so the read is not by the
    /// forward key (issue #3063).
    #[error("no param of the readback maps from the forward key")]
    ReadbackWithoutKey,
    /// A readback param maps from an `$.args` value that no target param
    /// carries, so the token does not hold it (issue #3063).
    #[error("the readback param {param} maps from a value that no target param carries")]
    UnboundReadParam {
        /// The param.
        param: String,
    },
    /// A readback on an inverse that has no `$.result` target or no
    /// `requires_key_readback`. It would confirm nothing (issue #3063).
    #[error("the readback confirms no result target")]
    UnusedReadback,
    /// A classify read on an entry with no inverse (issue #3063).
    #[error("the classify read has no inverse to prove")]
    ClassifyWithoutInverse,
    /// The classify read and the readback call one tool with two digests.
    #[error("the classify read and the readback pin two digests for one tool")]
    ReadDigestConflict,
}

/// Why a live definition does not match the pin of its entry.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum PinError {
    /// The name of a live definition is not the tool of the entry.
    #[error("the definition is named {live:?}, not {expected}")]
    Name {
        /// The tool that the entry names.
        expected: String,
        /// The `name` of the live definition, if it has a string one.
        live: Option<String>,
    },
    /// The server no longer lists the forward tool (issue #3057).
    #[error("the server lists no forward definition")]
    ForwardMissing,
    /// The live forward definition has another digest.
    #[error("the forward definition changed: pinned {pinned}, live {live}")]
    Forward {
        /// The pinned digest.
        pinned: String,
        /// The digest of the live definition.
        live: String,
    },
    /// The live inverse definition has another digest.
    #[error("the inverse definition changed: pinned {pinned}, live {live}")]
    Inverse {
        /// The pinned digest.
        pinned: String,
        /// The digest of the live definition.
        live: String,
    },
    /// The entry has an inverse, but the server lists no definition of it.
    #[error("the server lists no inverse definition")]
    InverseMissing,
    /// The inverse schema requires a param that no source fills, so an undo
    /// would need a model value for it.
    #[error("the inverse requires the param {param}, which has no source")]
    FreeParam {
        /// The param.
        param: String,
    },
    /// The entry has a read, but the server lists no definition of it
    /// (issue #3063).
    #[error("the server lists no definition of the read {tool}")]
    ReadMissing {
        /// The read tool.
        tool: String,
    },
    /// The live definition of a read has another digest (issue #3063).
    #[error("the definition of the read {tool} changed: pinned {pinned}, live {live}")]
    Read {
        /// The read tool.
        tool: String,
        /// The pinned digest.
        pinned: String,
        /// The digest of the live definition.
        live: String,
    },
    /// The schema of a read requires a param that no source fills (issue
    /// #3063).
    #[error("the read {tool} requires the param {param}, which has no source")]
    ReadFreeParam {
        /// The read tool.
        tool: String,
        /// The param.
        param: String,
    },
}

/// A path into an object: one or more segments, written with `.` between
/// them.
///
/// A segment is one or more ASCII letters, digits, `_` or `-`. A segment of
/// digits also indexes an array. A key that holds any other character
/// cannot be named, so a pointer never needs an escape.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Pointer {
    /// The segments, in order. Never empty.
    segments: Vec<String>,
}

impl Pointer {
    /// The pointer that `text` spells, or `None` if it is not well formed.
    fn parse(text: &str) -> Option<Self> {
        let mut segments = Vec::new();
        for segment in text.split('.') {
            let well_formed = !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
            if !well_formed {
                return None;
            }
            segments.push(segment.to_owned());
        }
        Some(Self { segments })
    }

    /// The segments, in order. Never empty.
    #[must_use]
    pub fn segments(&self) -> &[String] {
        &self.segments
    }

    /// The value at this pointer in `value`, or `None` when no value is
    /// there (issue #3063). A segment of digits also indexes an array. A
    /// JSON `null` reads as no value, so it never binds a target.
    #[must_use]
    pub fn lookup<'a>(&self, value: &'a Value) -> Option<&'a Value> {
        let mut at = value;
        for segment in &self.segments {
            at = match at {
                Value::Object(map) => map.get(segment)?,
                Value::Array(items) => items.get(segment.parse::<usize>().ok()?)?,
                Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => return None,
            };
        }
        (!at.is_null()).then_some(at)
    }
}

impl fmt::Display for Pointer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.segments.join("."))
    }
}

/// The source of one target param of an inverse (R28).
///
/// It is written as text: `$.args.<pointer>`, `$.key` or
/// `$.result.<pointer>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Source {
    /// A value of the forward arguments, as the forward call sent them.
    Args(Pointer),
    /// The forward effect key, as the harness filled it.
    Key,
    /// A value of the structured result of the forward. It binds only after
    /// a readback by the forward key confirmed it.
    Result(Pointer),
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Args(pointer) => write!(f, "$.{ARGS_ROOT}.{pointer}"),
            Self::Key => write!(f, "$.{KEY_ROOT}"),
            Self::Result(pointer) => write!(f, "$.{RESULT_ROOT}.{pointer}"),
        }
    }
}

/// What the entry of a target param allows a source to read.
#[derive(Debug, Clone, Copy)]
struct SourceRules {
    /// Whether the forward sends a key.
    key_sent: bool,
    /// Whether the inverse binds a result target only after a key
    /// readback.
    readback: bool,
}

/// The source that `value` spells for the target param `param`.
///
/// # Errors
///
/// Returns a [`Refusal`] for a constant, model text, a free param, an
/// unknown root or a bad pointer. Also returns one for an unconfirmed result
/// and for a key that the forward never sends.
fn parse_source(param: &str, value: &Value, rules: SourceRules) -> Result<Source, Refusal> {
    let refused = |make: fn(String) -> Refusal| Err(make(param.to_owned()));
    let text = match value {
        Value::Null => return refused(|param| Refusal::FreeParam { param }),
        Value::String(text) => text.as_str(),
        Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            return refused(|param| Refusal::Constant { param });
        }
    };
    if text.is_empty() {
        return refused(|param| Refusal::FreeParam { param });
    }
    if !text.starts_with('$') {
        return refused(|param| Refusal::Constant { param });
    }
    if text == "$" || text == "$." {
        return refused(|param| Refusal::BadPointer { param });
    }
    let Some(path) = text.strip_prefix("$.") else {
        return refused(|param| Refusal::UnknownSource { param });
    };
    let (root, rest) = match path.split_once('.') {
        Some((root, rest)) => (root, Some(rest)),
        None => (path, None),
    };
    let pointer = rest.map(Pointer::parse);
    match (root, pointer) {
        (ARGS_ROOT, Some(Some(pointer))) => Ok(Source::Args(pointer)),
        (KEY_ROOT, None) if rules.key_sent => Ok(Source::Key),
        (KEY_ROOT, None) => refused(|param| Refusal::KeyNotSent { param }),
        (RESULT_ROOT, Some(Some(pointer))) if rules.readback && rules.key_sent => {
            Ok(Source::Result(pointer))
        }
        (RESULT_ROOT, Some(Some(_))) => refused(|param| Refusal::UnconfirmedResult { param }),
        (ARGS_ROOT | KEY_ROOT | RESULT_ROOT, _) => refused(|param| Refusal::BadPointer { param }),
        (root, _) if MODEL_TEXT_ROOTS.contains(&root) => {
            refused(|param| Refusal::ModelText { param })
        }
        _ => refused(|param| Refusal::UnknownSource { param }),
    }
}

/// What admits the inverse of an entry (issue #3063).
///
/// A target from `$.args` proves nothing about the prior state. A forward
/// `add_member` can succeed for a user who was already a member. So the
/// adapter admits an inverse only with one of two proofs. Without one, the
/// forward gates as `Irreversible` and its compensation is `Unsupported`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Proof {
    /// No proof: no inverse, a classify read missing for an inverse of
    /// `$.args` and `$.key` targets, or a readback missing for a `$.result`
    /// target.
    None,
    /// A classify read captures the prior state before the forward. A
    /// forward of a target that already holds the effect mints no token.
    Classify,
    /// A readback by the forward key confirms each `$.result` target before
    /// the inverse. The target is unconfirmed at the decision, so the
    /// forward is `Residue` at best and the table asks for it.
    Readback,
}

/// One checked read of the server of the forward (issue #3063).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadEntry {
    /// The read tool on the server of the forward.
    tool: String,
    /// The digest of the canonical read definition.
    read_digest: String,
    /// Each param of the read and its source. Never `$.result`.
    params: BTreeMap<String, Source>,
}

impl ReadEntry {
    /// The read tool on the server of the forward.
    #[must_use]
    pub fn tool(&self) -> &str {
        &self.tool
    }

    /// The digest of the canonical read definition.
    #[must_use]
    pub fn read_digest(&self) -> &str {
        &self.read_digest
    }

    /// Each param of the read and its source. Never `$.result`.
    #[must_use]
    pub const fn params(&self) -> &BTreeMap<String, Source> {
        &self.params
    }

    /// The value that the entry digest hashes for this read.
    fn hashed_value(&self) -> Map<String, Value> {
        let mut map = Map::new();
        map.insert("tool".to_owned(), Value::from(self.tool.as_str()));
        map.insert(
            "read_digest".to_owned(),
            Value::from(self.read_digest.as_str()),
        );
        let mut params = Map::new();
        for (param, source) in &self.params {
            params.insert(param.clone(), Value::from(source.to_string()));
        }
        map.insert("params".to_owned(), Value::Object(params));
        map
    }

    /// Check the live definition of the read against its pin.
    fn check(&self, definition: Option<&Value>) -> Result<(), PinError> {
        let definition = definition.ok_or_else(|| PinError::ReadMissing {
            tool: self.tool.clone(),
        })?;
        check_name(definition, &self.tool)?;
        let live = definition_digest(definition);
        if live != self.read_digest {
            return Err(PinError::Read {
                tool: self.tool.clone(),
                pinned: self.read_digest.clone(),
                live,
            });
        }
        let required = definition
            .pointer("/inputSchema/required")
            .and_then(Value::as_array);
        for param in required.into_iter().flatten() {
            let Some(param) = param.as_str() else {
                continue;
            };
            if !self.params.contains_key(param) {
                return Err(PinError::ReadFreeParam {
                    tool: self.tool.clone(),
                    param: param.to_owned(),
                });
            }
        }
        Ok(())
    }
}

/// The checked classify read of an entry (issue #3063).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassifyEntry {
    /// The read.
    read: ReadEntry,
    /// The pointer of the answer in the structured result of the read.
    present: Pointer,
}

impl ClassifyEntry {
    /// The read.
    #[must_use]
    pub const fn read(&self) -> &ReadEntry {
        &self.read
    }

    /// The pointer of the answer in the structured result of the read. It
    /// reads `true` when the target already holds the effect.
    #[must_use]
    pub const fn present(&self) -> &Pointer {
        &self.present
    }
}

/// The checked inverse of an entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InverseEntry {
    /// The inverse tool on the server of the forward.
    tool: String,
    /// The digest of the canonical inverse definition.
    inverse_digest: String,
    /// The scope of the inverse, never wider than the forward.
    scope: ToolEffect,
    /// Whether a result target binds only after a key readback.
    requires_key_readback: bool,
    /// Each param of the inverse call and its source. Never empty.
    target_params: BTreeMap<String, Source>,
    /// The key readback that confirms each `$.result` target.
    readback: Option<ReadEntry>,
}

impl InverseEntry {
    /// The inverse tool on the server of the forward.
    #[must_use]
    pub fn tool(&self) -> &str {
        &self.tool
    }

    /// The digest of the canonical inverse definition.
    #[must_use]
    pub fn inverse_digest(&self) -> &str {
        &self.inverse_digest
    }

    /// The scope of the inverse, never wider than the forward.
    #[must_use]
    pub const fn scope(&self) -> ToolEffect {
        self.scope
    }

    /// Whether a result target binds only after a key readback. Load
    /// refuses a result target without one.
    #[must_use]
    pub const fn requires_key_readback(&self) -> bool {
        self.requires_key_readback
    }

    /// Each param of the inverse call and its source. Never empty.
    #[must_use]
    pub const fn target_params(&self) -> &BTreeMap<String, Source> {
        &self.target_params
    }

    /// Whether a target param maps from `$.result` (issue #3063).
    #[must_use]
    pub fn binds_result(&self) -> bool {
        self.target_params
            .values()
            .any(|source| matches!(source, Source::Result(_)))
    }

    /// The key readback that confirms each `$.result` target, if the entry
    /// declares one (issue #3063).
    #[must_use]
    pub const fn readback(&self) -> Option<&ReadEntry> {
        self.readback.as_ref()
    }

    /// The value that the entry digest hashes for this inverse.
    fn hashed_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("tool".to_owned(), Value::from(self.tool.as_str()));
        map.insert(
            "inverse_digest".to_owned(),
            Value::from(self.inverse_digest.as_str()),
        );
        map.insert("scope".to_owned(), Value::from(self.scope.as_str()));
        if self.requires_key_readback {
            map.insert("requires_key_readback".to_owned(), Value::Bool(true));
        }
        let mut params = Map::new();
        for (param, source) in &self.target_params {
            params.insert(param.clone(), Value::from(source.to_string()));
        }
        map.insert("target_params".to_owned(), Value::Object(params));
        if let Some(readback) = &self.readback {
            map.insert(
                "readback".to_owned(),
                Value::Object(readback.hashed_value()),
            );
        }
        Value::Object(map)
    }
}

/// One checked entry of the manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "each flag is one operator override of section 5.1, read on its own"
)]
pub struct Entry {
    /// The name of the MCP server.
    server: String,
    /// The name of the tool on the server.
    tool: String,
    /// The digest of the canonical forward definition.
    forward_digest: String,
    /// The granted scope.
    scope: ToolEffect,
    /// The granted class: `Residue` or `Irreversible`.
    class: Reversibility,
    /// See [`EntryConfig::idempotent`].
    idempotent: bool,
    /// See [`EntryConfig::reconciles`].
    reconciles: bool,
    /// See [`EntryConfig::retriable`].
    retriable: bool,
    /// See [`EntryConfig::trusts_refusal`].
    trusts_refusal: bool,
    /// See [`EntryConfig::key_param`].
    key_param: Option<String>,
    /// See [`EntryConfig::precondition_param`].
    precondition_param: Option<String>,
    /// The checked inverse.
    inverse: Option<InverseEntry>,
    /// The checked classify read.
    classify: Option<ClassifyEntry>,
    /// The digest of [`Entry::hashed_value`].
    digest: String,
}

impl Entry {
    /// The name of the MCP server.
    #[must_use]
    pub fn server(&self) -> &str {
        &self.server
    }

    /// The name of the tool on the server.
    #[must_use]
    pub fn tool(&self) -> &str {
        &self.tool
    }

    /// The digest of the canonical forward definition.
    #[must_use]
    pub fn forward_digest(&self) -> &str {
        &self.forward_digest
    }

    /// The granted scope.
    #[must_use]
    pub const fn scope(&self) -> ToolEffect {
        self.scope
    }

    /// The granted class: `Residue` or `Irreversible`, never `Clean`.
    #[must_use]
    pub const fn class(&self) -> Reversibility {
        self.class
    }

    /// Whether the operator declares the tool idempotent.
    #[must_use]
    pub const fn idempotent(&self) -> bool {
        self.idempotent
    }

    /// Whether the operator declares that the tool reconciles by its key.
    #[must_use]
    pub const fn reconciles(&self) -> bool {
        self.reconciles
    }

    /// Whether the operator declares the call retriable.
    #[must_use]
    pub const fn retriable(&self) -> bool {
        self.retriable
    }

    /// Whether a refusal of the server means that nothing happened.
    #[must_use]
    pub const fn trusts_refusal(&self) -> bool {
        self.trusts_refusal
    }

    /// The forward param that carries the effect key.
    #[must_use]
    pub fn key_param(&self) -> Option<&str> {
        self.key_param.as_deref()
    }

    /// The forward param that carries the precondition.
    #[must_use]
    pub fn precondition_param(&self) -> Option<&str> {
        self.precondition_param.as_deref()
    }

    /// The checked inverse, if the entry has one.
    #[must_use]
    pub const fn inverse(&self) -> Option<&InverseEntry> {
        self.inverse.as_ref()
    }

    /// The checked classify read, if the entry has one (issue #3063).
    #[must_use]
    pub const fn classify(&self) -> Option<&ClassifyEntry> {
        self.classify.as_ref()
    }

    /// What admits the inverse of the entry (issue #3063).
    ///
    /// An inverse with a `$.result` target needs a readback. Any other
    /// inverse needs a classify read. A classify read does not confirm a
    /// result target, because it runs before the forward.
    #[must_use]
    pub fn proof(&self) -> Proof {
        let Some(inverse) = &self.inverse else {
            return Proof::None;
        };
        if inverse.binds_result() {
            if inverse.readback.is_some() {
                Proof::Readback
            } else {
                Proof::None
            }
        } else if self.classify.is_some() {
            Proof::Classify
        } else {
            Proof::None
        }
    }

    /// The digest of the whole entry, as `sha256:<hex>`.
    ///
    /// It hashes the canonical text of [`Entry::hashed_value`]. So a change
    /// of any field, the pair and both pins included, gives a new digest. A
    /// waiver or a demotion keyed by the old digest then matches nothing.
    #[must_use]
    pub fn entry_digest(&self) -> &str {
        &self.digest
    }

    /// The value that [`Entry::entry_digest`] hashes.
    ///
    /// It holds every field. It leaves out a flag at `false`, a param at
    /// `None` and an absent inverse. So a config that spells out a default
    /// and one that omits it pin one entry. A source is written as its
    /// text, and a scope and a class as their wire names.
    #[must_use]
    pub fn hashed_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("server".to_owned(), Value::from(self.server.as_str()));
        map.insert("tool".to_owned(), Value::from(self.tool.as_str()));
        map.insert(
            "forward_digest".to_owned(),
            Value::from(self.forward_digest.as_str()),
        );
        map.insert("scope".to_owned(), Value::from(self.scope.as_str()));
        map.insert("class".to_owned(), Value::from(class_name(self.class)));
        for (name, set) in [
            ("idempotent", self.idempotent),
            ("reconciles", self.reconciles),
            ("retriable", self.retriable),
            ("trusts_refusal", self.trusts_refusal),
        ] {
            if set {
                map.insert(name.to_owned(), Value::Bool(true));
            }
        }
        for (name, param) in [
            ("key_param", &self.key_param),
            ("precondition_param", &self.precondition_param),
        ] {
            if let Some(param) = param {
                map.insert(name.to_owned(), Value::from(param.as_str()));
            }
        }
        if let Some(inverse) = &self.inverse {
            map.insert("inverse".to_owned(), inverse.hashed_value());
        }
        if let Some(classify) = &self.classify {
            let mut read = classify.read.hashed_value();
            read.insert(
                "present".to_owned(),
                Value::from(classify.present.to_string()),
            );
            map.insert("classify".to_owned(), Value::Object(read));
        }
        Value::Object(map)
    }

    /// Check the live definitions of the reads of this entry against their
    /// pins (issue #3063).
    ///
    /// `definition` gives the whole tool object of a name, as `tools/list`
    /// returns it. An entry with no read passes.
    ///
    /// # Errors
    ///
    /// Returns a [`PinError`] when a read is not listed, its name or digest
    /// differs, or its schema requires a param with no source.
    pub fn check_reads<'a>(
        &self,
        definition: impl Fn(&str) -> Option<&'a Value>,
    ) -> Result<(), PinError> {
        if let Some(classify) = &self.classify {
            classify.read.check(definition(&classify.read.tool))?;
        }
        if let Some(readback) = self.inverse.as_ref().and_then(InverseEntry::readback) {
            readback.check(definition(&readback.tool))?;
        }
        Ok(())
    }

    /// Check live definitions against the pins of this entry.
    ///
    /// `forward` and `inverse` are whole tool objects, as `tools/list`
    /// returns them. `inverse` is read only when the entry has an inverse.
    ///
    /// # Errors
    ///
    /// Returns a [`PinError`] when a name differs, a digest differs, the
    /// inverse definition is missing, or the inverse schema requires a
    /// param with no source.
    pub fn check_definitions(
        &self,
        forward: &Value,
        inverse: Option<&Value>,
    ) -> Result<(), PinError> {
        check_name(forward, &self.tool)?;
        let live = definition_digest(forward);
        if live != self.forward_digest {
            return Err(PinError::Forward {
                pinned: self.forward_digest.clone(),
                live,
            });
        }
        let Some(entry) = &self.inverse else {
            return Ok(());
        };
        let definition = inverse.ok_or(PinError::InverseMissing)?;
        check_name(definition, &entry.tool)?;
        let live = definition_digest(definition);
        if live != entry.inverse_digest {
            return Err(PinError::Inverse {
                pinned: entry.inverse_digest.clone(),
                live,
            });
        }
        let required = definition
            .pointer("/inputSchema/required")
            .and_then(Value::as_array);
        for param in required.into_iter().flatten() {
            let Some(param) = param.as_str() else {
                continue;
            };
            if !entry.target_params.contains_key(param) {
                return Err(PinError::FreeParam {
                    param: param.to_owned(),
                });
            }
        }
        Ok(())
    }
}

/// Refuse a definition whose `name` is not `expected`.
fn check_name(definition: &Value, expected: &str) -> Result<(), PinError> {
    let live = definition.get("name").and_then(Value::as_str);
    if live == Some(expected) {
        Ok(())
    } else {
        Err(PinError::Name {
            expected: expected.to_owned(),
            live: live.map(str::to_owned),
        })
    }
}

/// The wire name of a class.
const fn class_name(class: Reversibility) -> &'static str {
    match class {
        Reversibility::Clean => "clean",
        Reversibility::Residue => "residue",
        Reversibility::Irreversible => "irreversible",
        Reversibility::Unknown => "unknown",
    }
}

/// Refuse an empty name.
const fn check_name_text(name: &str) -> Result<(), Refusal> {
    if name.is_empty() {
        Err(Refusal::EmptyName)
    } else {
        Ok(())
    }
}

/// Refuse a text that is not a digest.
fn check_digest(value: &str) -> Result<(), Refusal> {
    if is_digest(value) {
        Ok(())
    } else {
        Err(Refusal::BadDigest {
            value: value.to_owned(),
        })
    }
}

/// Check the inverse of `entry`.
fn check_inverse(entry: &EntryConfig, inverse: &InverseConfig) -> Result<InverseEntry, Refusal> {
    check_name_text(&inverse.tool)?;
    check_digest(&inverse.inverse_digest)?;
    let same_tool = inverse.tool == entry.tool;
    if same_tool && inverse.inverse_digest != entry.forward_digest {
        return Err(Refusal::InverseDigestConflict);
    }
    if inverse.scope > entry.scope {
        return Err(Refusal::WiderInverse {
            forward: entry.scope,
            inverse: inverse.scope,
        });
    }
    if inverse.target_params.is_empty() {
        return Err(Refusal::NoTargetParams);
    }
    let rules = SourceRules {
        key_sent: entry.key_param.is_some(),
        readback: inverse.requires_key_readback,
    };
    let mut target_params = BTreeMap::new();
    for (param, value) in &inverse.target_params {
        check_name_text(param)?;
        let source = parse_source(param, value, rules)?;
        target_params.insert(param.clone(), source);
    }
    let readback = match &inverse.readback {
        Some(readback) => Some(check_readback(entry, inverse, readback, &target_params)?),
        None => None,
    };
    Ok(InverseEntry {
        tool: inverse.tool.clone(),
        inverse_digest: inverse.inverse_digest.clone(),
        scope: inverse.scope,
        requires_key_readback: inverse.requires_key_readback,
        target_params,
        readback,
    })
}

/// Check the tool, the digest and the params of one read (issue #3063).
///
/// A read never names the forward tool or the inverse tool, because both
/// write. A param maps from `$.args` or `$.key`, never from `$.result`.
fn check_read(
    entry: &EntryConfig,
    tool: &str,
    read_digest: &str,
    params: &BTreeMap<String, Value>,
) -> Result<ReadEntry, Refusal> {
    check_name_text(tool)?;
    check_digest(read_digest)?;
    let inverse = entry.inverse.as_ref().map(|inverse| inverse.tool.as_str());
    if tool == entry.tool || inverse == Some(tool) {
        return Err(Refusal::ReadIsWrite {
            tool: tool.to_owned(),
        });
    }
    let rules = SourceRules {
        key_sent: entry.key_param.is_some(),
        readback: false,
    };
    let mut checked = BTreeMap::new();
    for (param, value) in params {
        check_name_text(param)?;
        let text = value.as_str().unwrap_or_default();
        if text == "$.result" || text.starts_with("$.result.") {
            return Err(Refusal::ReadFromResult {
                param: param.clone(),
            });
        }
        checked.insert(param.clone(), parse_source(param, value, rules)?);
    }
    Ok(ReadEntry {
        tool: tool.to_owned(),
        read_digest: read_digest.to_owned(),
        params: checked,
    })
}

/// Check the key readback of an inverse whose checked targets are
/// `targets` (issue #3063).
///
/// The readback confirms `$.result` targets only, so an inverse with none,
/// or with no `requires_key_readback`, refuses it. One param at least maps
/// from `$.key`, so the read finds the effect of the forward key. An
/// `$.args` source must also be the source of a target param, because the
/// compensation reads its value from the token.
fn check_readback(
    entry: &EntryConfig,
    inverse: &InverseConfig,
    readback: &ReadbackConfig,
    targets: &BTreeMap<String, Source>,
) -> Result<ReadEntry, Refusal> {
    let binds_result = targets
        .values()
        .any(|source| matches!(source, Source::Result(_)));
    if !(inverse.requires_key_readback && binds_result) {
        return Err(Refusal::UnusedReadback);
    }
    let read = check_read(
        entry,
        &readback.tool,
        &readback.read_digest,
        &readback.params,
    )?;
    if !read.params.values().any(|source| *source == Source::Key) {
        return Err(Refusal::ReadbackWithoutKey);
    }
    for (param, source) in &read.params {
        let carried = *source == Source::Key || targets.values().any(|target| target == source);
        if !carried {
            return Err(Refusal::UnboundReadParam {
                param: param.clone(),
            });
        }
    }
    Ok(read)
}

/// Check the classify read of `entry` (issue #3063).
fn check_classify(
    entry: &EntryConfig,
    classify: &ClassifyConfig,
) -> Result<ClassifyEntry, Refusal> {
    let Some(inverse) = &entry.inverse else {
        return Err(Refusal::ClassifyWithoutInverse);
    };
    if classify.params.is_empty() {
        return Err(Refusal::NoReadParams);
    }
    let read = check_read(
        entry,
        &classify.tool,
        &classify.read_digest,
        &classify.params,
    )?;
    let present = Pointer::parse(&classify.present).ok_or_else(|| Refusal::BadPointer {
        param: "present".to_owned(),
    })?;
    let conflict = inverse.readback.as_ref().is_some_and(|readback| {
        readback.tool == classify.tool && readback.read_digest != classify.read_digest
    });
    if conflict {
        return Err(Refusal::ReadDigestConflict);
    }
    Ok(ClassifyEntry { read, present })
}

/// Check one entry and give its checked form.
fn check_entry(config: &EntryConfig) -> Result<Entry, Refusal> {
    check_name_text(&config.server)?;
    check_name_text(&config.tool)?;
    check_digest(&config.forward_digest)?;
    match config.class {
        Reversibility::Clean => return Err(Refusal::CleanGrant),
        Reversibility::Unknown => return Err(Refusal::UnknownClass),
        Reversibility::Residue | Reversibility::Irreversible => {}
    }
    for param in [&config.key_param, &config.precondition_param]
        .into_iter()
        .flatten()
    {
        check_name_text(param)?;
    }
    if let (Some(key), Some(precondition)) = (&config.key_param, &config.precondition_param)
        && key == precondition
    {
        return Err(Refusal::SameParam { param: key.clone() });
    }
    let inverse = match &config.inverse {
        Some(inverse) => Some(check_inverse(config, inverse)?),
        None => None,
    };
    let classify = match &config.classify {
        Some(classify) => Some(check_classify(config, classify)?),
        None => None,
    };
    let mut entry = Entry {
        server: config.server.clone(),
        tool: config.tool.clone(),
        forward_digest: config.forward_digest.clone(),
        scope: config.scope,
        class: config.class,
        idempotent: config.idempotent,
        reconciles: config.reconciles,
        retriable: config.retriable,
        trusts_refusal: config.trusts_refusal,
        key_param: config.key_param.clone(),
        precondition_param: config.precondition_param.clone(),
        inverse,
        classify,
        digest: String::new(),
    };
    entry.digest = digest_of(canonical_json(&entry.hashed_value()).as_bytes());
    Ok(entry)
}

/// The checked operator manifest, keyed `(server, tool)`.
///
/// It lives in operator config, never in the database (O26). A recorded
/// `entry_digest` detects a change instead.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Manifest {
    /// The entries, by server and then by tool.
    entries: BTreeMap<String, BTreeMap<String, Entry>>,
}

impl Manifest {
    /// A manifest with no entry. Every imported tool then gates at
    /// `(External, Irreversible)`.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    /// Check every entry of `config` and give the manifest.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Refused`] for the first entry that a check
    /// refuses, and [`ManifestError::Duplicate`] for a second entry of one
    /// pair. A refusal refuses the whole manifest, so no entry of a bad
    /// config is in use.
    pub fn load(config: &ManifestConfig) -> Result<Self, ManifestError> {
        let mut entries: BTreeMap<String, BTreeMap<String, Entry>> = BTreeMap::new();
        for raw in &config.entries {
            let entry = check_entry(raw).map_err(|refusal| ManifestError::Refused {
                server: raw.server.clone(),
                tool: raw.tool.clone(),
                refusal,
            })?;
            let tools = entries.entry(entry.server.clone()).or_default();
            if tools.contains_key(&entry.tool) {
                return Err(ManifestError::Duplicate {
                    server: entry.server,
                    tool: entry.tool,
                });
            }
            tools.insert(entry.tool.clone(), entry);
        }
        Ok(Self { entries })
    }

    /// Parse operator config as JSON and load it.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Parse`] for text that is not a manifest,
    /// an unknown key included, and every error of [`Manifest::load`].
    pub fn from_json(text: &str) -> Result<Self, ManifestError> {
        let config: ManifestConfig = serde_json::from_str(text)?;
        Self::load(&config)
    }

    /// The entry of `(server, tool)`, if the operator wrote one.
    #[must_use]
    pub fn entry(&self, server: &str, tool: &str) -> Option<&Entry> {
        self.entries.get(server)?.get(tool)
    }

    /// Every entry, ordered by server and then by tool.
    pub fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.entries.values().flat_map(BTreeMap::values)
    }

    /// The number of entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.values().map(BTreeMap::len).sum()
    }

    /// Whether the manifest has no entry.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}
