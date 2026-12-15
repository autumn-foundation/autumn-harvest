//! The validated codes, ids and bounded lists of a ledger record.
//!
//! A record holds codes, ids, times and keyed digests only (R29). Each type
//! here checks its value when it is built and when it is decoded. So a
//! receiver or a store never acts on a value that failed the check.

use std::borrow::Cow;

use serde::{Deserialize, Serialize};

use super::WriteLedgerError;

/// The longest [`LedgerCode`], in bytes.
pub const MAX_LEDGER_CODE_BYTES: usize = 64;

/// The longest [`LedgerId`], in bytes.
pub const MAX_LEDGER_ID_BYTES: usize = 128;

/// The most entries of a [`LedgerTags`] or a [`LedgerCodes`] list.
///
/// A list over the cap is refused, never cut. The agent mapping keeps the
/// first entries and sets `truncated` on the entry.
pub const MAX_LEDGER_TAGS: usize = 16;

/// A fixed code, such as `residue` or `swarm.lease`.
///
/// A code is 1 to [`MAX_LEDGER_CODE_BYTES`] bytes of `a-z`, `0-9`, `_`,
/// `.`, `:` and `-`. The charset holds no space, quote or `@`. So a code
/// cannot carry an email address, free text or JSON.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct LedgerCode(Cow<'static, str>);

impl LedgerCode {
    /// Check `text` and keep it as a code.
    ///
    /// # Errors
    ///
    /// [`WriteLedgerError::CodeLength`] or [`WriteLedgerError::CodeCharset`]
    /// when `text` is not a code.
    pub fn new(text: &str) -> Result<Self, WriteLedgerError> {
        if text.is_empty() || text.len() > MAX_LEDGER_CODE_BYTES {
            return Err(WriteLedgerError::CodeLength(text.len()));
        }
        if !text.bytes().all(code_byte) {
            return Err(WriteLedgerError::CodeCharset);
        }
        Ok(Self(Cow::Owned(text.to_owned())))
    }

    /// Keep a fixed `text` as a code, in a `const` item.
    ///
    /// Use it only to define a `const`. The compiler then runs the check, so
    /// an invalid literal fails the build and no run-time path can panic.
    ///
    /// # Panics
    ///
    /// When `text` is not a code. In a `const` item, that is a build error.
    #[must_use]
    pub const fn from_static(text: &'static str) -> Self {
        assert!(static_code(text), "not a ledger code");
        Self(Cow::Borrowed(text))
    }

    /// The code text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for LedgerCode {
    type Error = WriteLedgerError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(&text)
    }
}

impl From<LedgerCode> for String {
    fn from(code: LedgerCode) -> Self {
        code.0.into_owned()
    }
}

impl std::fmt::Display for LedgerCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// An identifier, such as a tool name or the provider id of a call.
///
/// An id is 1 to [`MAX_LEDGER_ID_BYTES`] bytes of ASCII letters, digits,
/// `_`, `.`, `:`, `/` and `-`. The charset holds no space, quote or `@`.
/// So an id cannot carry an email address, free text or JSON.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct LedgerId(String);

impl LedgerId {
    /// Check `text` and keep it as an id.
    ///
    /// # Errors
    ///
    /// [`WriteLedgerError::IdLength`] or [`WriteLedgerError::IdCharset`]
    /// when `text` is not an id.
    pub fn new(text: &str) -> Result<Self, WriteLedgerError> {
        if text.is_empty() || text.len() > MAX_LEDGER_ID_BYTES {
            return Err(WriteLedgerError::IdLength(text.len()));
        }
        if !text.bytes().all(id_byte) {
            return Err(WriteLedgerError::IdCharset);
        }
        Ok(Self(text.to_owned()))
    }

    /// The id text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for LedgerId {
    type Error = WriteLedgerError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(&text)
    }
}

impl From<LedgerId> for String {
    fn from(id: LedgerId) -> Self {
        id.0
    }
}

impl std::fmt::Display for LedgerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// One tagged code: a kind and the fixed code of the tool.
///
/// A residue, an irreversible effect and a compensation status each map to
/// one. `code` is `None` when the source holds no code, or when its code
/// failed the [`LedgerCode`] check. The kind still records.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerTag {
    /// The kind, such as `observation`.
    pub kind: LedgerCode,
    /// The fixed code, or `None`. It serializes as `null`.
    pub code: Option<LedgerCode>,
}

impl LedgerTag {
    /// The tag of `kind` with `code`.
    #[must_use]
    pub const fn new(kind: LedgerCode, code: Option<LedgerCode>) -> Self {
        Self { kind, code }
    }
}

/// A list of at most [`MAX_LEDGER_TAGS`] tags, in source order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "Vec<LedgerTag>", into = "Vec<LedgerTag>")]
pub struct LedgerTags(Vec<LedgerTag>);

impl LedgerTags {
    /// Keep `tags` as a list.
    ///
    /// # Errors
    ///
    /// [`WriteLedgerError::TooMany`] when `tags` holds more than
    /// [`MAX_LEDGER_TAGS`] entries.
    pub fn new(tags: Vec<LedgerTag>) -> Result<Self, WriteLedgerError> {
        if tags.len() > MAX_LEDGER_TAGS {
            return Err(WriteLedgerError::TooMany(tags.len()));
        }
        Ok(Self(tags))
    }

    /// The tags, in source order.
    #[must_use]
    pub fn as_slice(&self) -> &[LedgerTag] {
        &self.0
    }
}

impl TryFrom<Vec<LedgerTag>> for LedgerTags {
    type Error = WriteLedgerError;

    fn try_from(tags: Vec<LedgerTag>) -> Result<Self, Self::Error> {
        Self::new(tags)
    }
}

impl From<LedgerTags> for Vec<LedgerTag> {
    fn from(tags: LedgerTags) -> Self {
        tags.0
    }
}

/// A list of at most [`MAX_LEDGER_TAGS`] codes, in source order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "Vec<LedgerCode>", into = "Vec<LedgerCode>")]
pub struct LedgerCodes(Vec<LedgerCode>);

impl LedgerCodes {
    /// Keep `codes` as a list.
    ///
    /// # Errors
    ///
    /// [`WriteLedgerError::TooMany`] when `codes` holds more than
    /// [`MAX_LEDGER_TAGS`] entries.
    pub fn new(codes: Vec<LedgerCode>) -> Result<Self, WriteLedgerError> {
        if codes.len() > MAX_LEDGER_TAGS {
            return Err(WriteLedgerError::TooMany(codes.len()));
        }
        Ok(Self(codes))
    }

    /// The codes, in source order.
    #[must_use]
    pub fn as_slice(&self) -> &[LedgerCode] {
        &self.0
    }
}

impl TryFrom<Vec<LedgerCode>> for LedgerCodes {
    type Error = WriteLedgerError;

    fn try_from(codes: Vec<LedgerCode>) -> Result<Self, Self::Error> {
        Self::new(codes)
    }
}

impl From<LedgerCodes> for Vec<LedgerCode> {
    fn from(codes: LedgerCodes) -> Self {
        codes.0
    }
}

/// Whether `text` is a [`LedgerCode`], in a `const` context.
const fn static_code(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_LEDGER_CODE_BYTES {
        return false;
    }
    let mut index = 0;
    while index < bytes.len() {
        if !code_byte(bytes[index]) {
            return false;
        }
        index += 1;
    }
    true
}

/// Whether `byte` may appear in a [`LedgerCode`].
const fn code_byte(byte: u8) -> bool {
    matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b':' | b'-')
}

/// Whether `byte` may appear in a [`LedgerId`].
const fn id_byte(byte: u8) -> bool {
    matches!(
        byte,
        b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' | b'.' | b':' | b'/' | b'-'
    )
}
