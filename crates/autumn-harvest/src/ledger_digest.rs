//! Keyed digests of the write ledger (issue #3070, epic #2972).
//!
//! The write ledger is the opt-in evidence of agent writes for an auditor.
//! A ledger record must not become a second store of personal data (R29).
//! So it carries digests of values, never the values themselves.
//!
//! A plain SHA-256 of an email address or an amount yields to a dictionary.
//! So each digest here is an HMAC-SHA256 under a per-execution
//! [`LedgerKey`]. Erasure destroys that key. After that, nobody can test a
//! guess against an old digest, and the keyed chain over the digests still
//! verifies.
//!
//! This module is pure. It has no database code and builds without the `db`
//! feature. The Postgres store and the SQLite store both call it, so the
//! digest bytes are the same on each backend.
//!
//! # Formulas
//!
//! ```text
//! digest = HMAC-SHA256(key, DIGEST_DOMAIN || u8(len role) || role
//!                           || u64be(len value) || value)
//! sealed = key XOR HMAC-SHA256(root, SEAL_DOMAIN || execution uuid)
//! ```
//!
//! The length prefixes make the encoding canonical. No two pairs of role and
//! value give the same input bytes. The domain tags separate a ledger digest
//! and a key seal from the audit chain HMAC
//! ([`crate::audit_chain::CHAIN_DOMAIN`]).
//!
//! # Key hygiene
//!
//! - A [`LedgerKey`] comes only from the operating system RNG. No constructor
//!   takes raw bytes, so a key is never derived from execution data.
//! - The store keeps only the [`SealedLedgerKey`]. A database copy, a backup
//!   or a SQLite replica without the deployment [`LedgerRoot`] cannot unseal
//!   it.
//! - `Debug` never prints key or root bytes. The bytes are cleared on drop.
//! - [`LedgerDigest`] equality runs in constant time.
//!
//! # Example
//!
//! ```rust
//! use autumn_harvest::ledger_digest::{DigestRole, LedgerKey};
//!
//! let key = LedgerKey::generate();
//! let role = DigestRole::new("tool_args").unwrap();
//! let digest = key.digest(role, b"{\"to\":\"a@example.com\"}");
//! assert!(key.matches(role, b"{\"to\":\"a@example.com\"}", &digest));
//! assert!(!key.matches(role, b"{\"to\":\"b@example.com\"}", &digest));
//! ```

use hmac::{Hmac, KeyInit as _, Mac as _};
use rand::Rng as _;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::types::ExecutionId;

/// The domain tag of a ledger digest.
pub const DIGEST_DOMAIN: &[u8] = b"harvest-write-ledger-digest-v1";

/// The domain tag of the key seal.
pub const SEAL_DOMAIN: &[u8] = b"harvest-write-ledger-seal-v1";

/// Length in bytes of a [`LedgerKey`].
pub const LEDGER_KEY_BYTES: usize = 32;

/// Length in bytes of a [`LedgerRoot`].
pub const LEDGER_ROOT_BYTES: usize = 32;

/// Length in bytes of a [`LedgerDigest`].
pub const LEDGER_DIGEST_BYTES: usize = 32;

/// Length in bytes of a [`SealedLedgerKey`].
pub const SEALED_LEDGER_KEY_BYTES: usize = LEDGER_KEY_BYTES;

/// The longest [`DigestRole`] in bytes. The role length is one byte of the
/// digest input, so the bound must stay under 256.
pub const MAX_DIGEST_ROLE_BYTES: usize = 64;

/// The block size of SHA-256. An HMAC key pads to this length with zeros.
const SHA256_BLOCK_BYTES: usize = 64;

/// Why an input is not valid for this module.
///
/// No variant carries key, root or value bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum LedgerDigestError {
    /// The role is empty or longer than [`MAX_DIGEST_ROLE_BYTES`].
    #[error("a digest role must be 1 to {MAX_DIGEST_ROLE_BYTES} bytes, not {0}")]
    RoleLength(usize),
    /// The role holds a byte other than `a-z`, `0-9` or `_`.
    #[error("a digest role holds only a-z, 0-9 and _")]
    RoleCharset,
    /// The root is not exactly [`LEDGER_ROOT_BYTES`] long.
    #[error("a ledger root must be {LEDGER_ROOT_BYTES} bytes, not {0}")]
    RootLength(usize),
    /// A stored digest is not exactly [`LEDGER_DIGEST_BYTES`] long.
    #[error("a ledger digest must be {LEDGER_DIGEST_BYTES} bytes, not {0}")]
    DigestLength(usize),
    /// A stored sealed key is not exactly [`SEALED_LEDGER_KEY_BYTES`] long.
    #[error("a sealed ledger key must be {SEALED_LEDGER_KEY_BYTES} bytes, not {0}")]
    SealedKeyLength(usize),
    /// A digest text is not 64 lowercase hex characters (issue #3071).
    #[error("a ledger digest text must be 64 lowercase hex characters")]
    DigestHex,
}

/// The name of the field that a digest covers, such as `tool_args`.
///
/// The role is part of the digest input. So the same value under two roles
/// gives two unrelated digests. A role is 1 to [`MAX_DIGEST_ROLE_BYTES`]
/// bytes of `a-z`, `0-9` and `_`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DigestRole<'a>(&'a str);

impl<'a> DigestRole<'a> {
    /// Check `name` and make a role from it.
    ///
    /// # Errors
    ///
    /// [`LedgerDigestError::RoleLength`] or [`LedgerDigestError::RoleCharset`].
    pub fn new(name: &'a str) -> Result<Self, LedgerDigestError> {
        if name.is_empty() || name.len() > MAX_DIGEST_ROLE_BYTES {
            return Err(LedgerDigestError::RoleLength(name.len()));
        }
        for byte in name.bytes() {
            if !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_') {
                return Err(LedgerDigestError::RoleCharset);
            }
        }
        Ok(Self(name))
    }

    /// Keep a fixed `name` as a role, in a `const` item (issue #3073).
    ///
    /// Use it only to define a `const`. The compiler then runs the check, so
    /// an invalid literal fails the build and no run-time path can panic.
    ///
    /// # Panics
    ///
    /// When `name` is not a role. In a `const` item, that is a build error.
    #[must_use]
    pub const fn from_static(name: &'static str) -> DigestRole<'static> {
        let bytes = name.as_bytes();
        assert!(
            !bytes.is_empty() && bytes.len() <= MAX_DIGEST_ROLE_BYTES,
            "a role is 1 to 64 bytes"
        );
        let mut index = 0;
        while index < bytes.len() {
            let byte = bytes[index];
            assert!(
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_',
                "a role holds a-z, 0-9 and _ only"
            );
            index += 1;
        }
        DigestRole(name)
    }

    /// The role name.
    #[must_use]
    pub const fn as_str(&self) -> &'a str {
        self.0
    }
}

/// A random per-execution digest key. The bytes are cleared on drop.
///
/// The only constructors are [`LedgerKey::generate`], which reads the
/// operating system RNG, and [`SealedLedgerKey::unseal`]. No constructor
/// takes raw bytes, and no method returns them. The type is not `Clone`, so
/// each live copy of a key is explicit. `Debug` prints a placeholder.
///
/// No constructor takes bytes:
///
/// ```compile_fail
/// let key = autumn_harvest::ledger_digest::LedgerKey::from_bytes(&[0_u8; 32]);
/// ```
///
/// A key is not `Clone`:
///
/// ```compile_fail
/// let key = autumn_harvest::ledger_digest::LedgerKey::generate();
/// let copy = key.clone();
/// ```
pub struct LedgerKey(Box<Zeroizing<[u8; LEDGER_KEY_BYTES]>>);

impl LedgerKey {
    /// Make a new random key from the operating system RNG.
    #[must_use]
    pub fn generate() -> Self {
        let mut key = Box::new(Zeroizing::new([0_u8; LEDGER_KEY_BYTES]));
        rand::rand_core::UnwrapErr(rand::rngs::SysRng).fill_bytes(key.as_mut_slice());
        Self(key)
    }

    /// The keyed digest of `value` under `role`.
    #[must_use]
    pub fn digest(&self, role: DigestRole<'_>, value: &[u8]) -> LedgerDigest {
        let mut mac = keyed_mac(self.0.as_slice());
        mac.update(DIGEST_DOMAIN);
        // `DigestRole::new` bounds the length under 256, so one byte holds it.
        mac.update(&[u8::try_from(role.0.len()).unwrap_or(u8::MAX)]);
        mac.update(role.0.as_bytes());
        mac.update(&(value.len() as u64).to_be_bytes());
        mac.update(value);
        LedgerDigest(mac.finalize().into_bytes().into())
    }

    /// Whether `digest` is the digest of `value` under `role`.
    ///
    /// The comparison runs in constant time.
    #[must_use]
    pub fn matches(&self, role: DigestRole<'_>, value: &[u8], digest: &LedgerDigest) -> bool {
        self.digest(role, value) == *digest
    }

    /// Seal this key for storage beside the run of `execution`.
    ///
    /// The seal binds the execution id. So a sealed key copied to the row of
    /// another execution unseals to an unrelated key.
    #[must_use]
    pub fn seal(&self, root: &LedgerRoot, execution: ExecutionId) -> SealedLedgerKey {
        let pad = seal_pad(root, execution);
        let mut sealed = [0_u8; SEALED_LEDGER_KEY_BYTES];
        for (index, byte) in sealed.iter_mut().enumerate() {
            *byte = self.0[index] ^ pad[index];
        }
        SealedLedgerKey(sealed)
    }
}

impl std::fmt::Debug for LedgerKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LedgerKey(<redacted>)")
    }
}

/// The deployment root that seals each [`LedgerKey`]. The bytes are cleared
/// on drop.
///
/// The operator holds the root outside the database. The store records a
/// root id beside each sealed key, so a rotation keeps old roots usable.
/// Retiring a root shreds every key sealed under it. `Debug` prints a
/// placeholder.
pub struct LedgerRoot(Box<Zeroizing<[u8; LEDGER_ROOT_BYTES]>>);

impl LedgerRoot {
    /// Make a root from exactly [`LEDGER_ROOT_BYTES`] bytes.
    ///
    /// # Errors
    ///
    /// [`LedgerDigestError::RootLength`] when `bytes` has another length.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, LedgerDigestError> {
        if bytes.len() != LEDGER_ROOT_BYTES {
            return Err(LedgerDigestError::RootLength(bytes.len()));
        }
        let mut root = Box::new(Zeroizing::new([0_u8; LEDGER_ROOT_BYTES]));
        root.copy_from_slice(bytes);
        Ok(Self(root))
    }

    /// Make a new random root from the operating system RNG.
    #[must_use]
    pub fn generate() -> Self {
        let mut root = Box::new(Zeroizing::new([0_u8; LEDGER_ROOT_BYTES]));
        rand::rand_core::UnwrapErr(rand::rngs::SysRng).fill_bytes(root.as_mut_slice());
        Self(root)
    }
}

impl std::fmt::Debug for LedgerRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LedgerRoot(<redacted>)")
    }
}

/// A [`LedgerKey`] sealed under a [`LedgerRoot`], as the store keeps it.
///
/// The seal is a one-time pad from the root and the execution id. It has no
/// integrity check. Unsealing with the wrong root or the wrong execution
/// gives an unrelated key, whose digests match no stored digest. The store
/// picks the root by its recorded root id. `Debug` prints a placeholder.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SealedLedgerKey([u8; SEALED_LEDGER_KEY_BYTES]);

impl SealedLedgerKey {
    /// Read a sealed key from its stored bytes.
    ///
    /// # Errors
    ///
    /// [`LedgerDigestError::SealedKeyLength`] when `bytes` has another
    /// length.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, LedgerDigestError> {
        let sealed = <[u8; SEALED_LEDGER_KEY_BYTES]>::try_from(bytes)
            .map_err(|_| LedgerDigestError::SealedKeyLength(bytes.len()))?;
        Ok(Self(sealed))
    }

    /// The stored bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; SEALED_LEDGER_KEY_BYTES] {
        &self.0
    }

    /// Recover the key of `execution` with `root`.
    #[must_use]
    pub fn unseal(&self, root: &LedgerRoot, execution: ExecutionId) -> LedgerKey {
        let pad = seal_pad(root, execution);
        let mut key = Box::new(Zeroizing::new([0_u8; LEDGER_KEY_BYTES]));
        for (index, byte) in key.iter_mut().enumerate() {
            *byte = self.0[index] ^ pad[index];
        }
        LedgerKey(key)
    }
}

impl std::fmt::Debug for SealedLedgerKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SealedLedgerKey(<sealed>)")
    }
}

/// A 32-byte keyed digest of one value.
///
/// A digest is safe to store and to export. Without its key, nobody can test
/// a guess against it. `==` runs in constant time.
#[derive(Clone, Copy)]
pub struct LedgerDigest([u8; LEDGER_DIGEST_BYTES]);

impl LedgerDigest {
    /// Read a digest from its stored bytes.
    ///
    /// # Errors
    ///
    /// [`LedgerDigestError::DigestLength`] when `bytes` has another length.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, LedgerDigestError> {
        let digest = <[u8; LEDGER_DIGEST_BYTES]>::try_from(bytes)
            .map_err(|_| LedgerDigestError::DigestLength(bytes.len()))?;
        Ok(Self(digest))
    }

    /// The digest bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; LEDGER_DIGEST_BYTES] {
        &self.0
    }

    /// The digest as 64 lowercase hex characters.
    #[must_use]
    pub fn to_hex(&self) -> String {
        encode_hex32(&self.0)
    }

    /// Read a digest from 64 lowercase hex characters (issue #3071).
    ///
    /// The export writes this form. An uppercase digit is refused, so one
    /// digest has one text.
    ///
    /// # Errors
    ///
    /// [`LedgerDigestError::DigestHex`] when `text` has another form.
    pub fn from_hex(text: &str) -> Result<Self, LedgerDigestError> {
        decode_hex32(text)
            .map(Self)
            .ok_or(LedgerDigestError::DigestHex)
    }
}

impl serde::Serialize for LedgerDigest {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> serde::Deserialize<'de> for LedgerDigest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
        Self::from_hex(&text).map_err(serde::de::Error::custom)
    }
}

/// The 64 lowercase hex characters of 32 bytes.
pub(crate) fn encode_hex32(bytes: &[u8; 32]) -> String {
    let mut text = String::with_capacity(64);
    for byte in bytes {
        text.push(char::from(HEX[usize::from(byte >> 4)]));
        text.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    text
}

/// The 32 bytes of exactly 64 lowercase hex characters, or `None`.
pub(crate) fn decode_hex32(text: &str) -> Option<[u8; 32]> {
    let digits = text.as_bytes();
    if digits.len() != 64 {
        return None;
    }
    let mut out = [0_u8; 32];
    for (index, byte) in out.iter_mut().enumerate() {
        let high = hex_value(digits[index * 2])?;
        let low = hex_value(digits[index * 2 + 1])?;
        *byte = (high << 4) | low;
    }
    Some(out)
}

/// The value of one lowercase hex digit, or `None`.
const fn hex_value(digit: u8) -> Option<u8> {
    match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        _ => None,
    }
}

impl PartialEq for LedgerDigest {
    fn eq(&self, other: &Self) -> bool {
        constant_time_eq(&self.0, &other.0)
    }
}

impl Eq for LedgerDigest {}

impl std::fmt::Debug for LedgerDigest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LedgerDigest({})", self.to_hex())
    }
}

/// Lowercase hex digits.
const HEX: &[u8; 16] = b"0123456789abcdef";

/// An HMAC-SHA256 under a key of at most one block.
///
/// HMAC pads a short key with zeros to the block size. This function does
/// that padding itself, so the infallible `KeyInit::new` applies. The padded
/// copy is cleared on drop.
fn keyed_mac(key: &[u8]) -> Hmac<Sha256> {
    let mut padded = Zeroizing::new([0_u8; SHA256_BLOCK_BYTES]);
    let len = key.len().min(SHA256_BLOCK_BYTES);
    padded[..len].copy_from_slice(&key[..len]);
    Hmac::<Sha256>::new(&(*padded).into())
}

/// The one-time pad that seals the key of `execution` under `root`.
fn seal_pad(root: &LedgerRoot, execution: ExecutionId) -> Zeroizing<[u8; LEDGER_KEY_BYTES]> {
    let mut mac = keyed_mac(root.0.as_slice());
    mac.update(SEAL_DOMAIN);
    mac.update(execution.as_uuid().as_bytes());
    Zeroizing::new(mac.finalize().into_bytes().into())
}

/// A byte comparison with no early exit.
///
/// The length is public, so a length mismatch returns at once. `black_box`
/// stops the optimizer from turning the loop into an early-exit comparison.
pub(crate) fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0_u8;
    for (a, b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    std::hint::black_box(diff) == 0
}

#[cfg(test)]
mod tests {
    use sha2::Digest as _;

    use super::*;

    fn role(name: &str) -> DigestRole<'_> {
        DigestRole::new(name).expect("valid role")
    }

    #[test]
    fn a_ledger_digest_differs_from_plain_sha256() {
        let key = LedgerKey::generate();
        let value = b"alice@example.com";
        let digest = key.digest(role("tool_args"), value);
        let plain: [u8; 32] = Sha256::digest(value).into();
        assert_ne!(digest.as_bytes(), &plain, "a ledger digest must be keyed");
        let tagged: [u8; 32] = Sha256::digest([DIGEST_DOMAIN, value.as_slice()].concat()).into();
        assert_ne!(
            digest.as_bytes(),
            &tagged,
            "a ledger digest must be an HMAC"
        );
    }

    /// A key with fixed bytes. Only this test module can build one.
    fn fixed_key(byte: u8) -> LedgerKey {
        LedgerKey(Box::new(Zeroizing::new([byte; LEDGER_KEY_BYTES])))
    }

    fn execution(byte: u8) -> ExecutionId {
        ExecutionId::from_uuid(uuid::Uuid::from_bytes([byte; 16]))
    }

    /// The digest input of the module formula, built by hand.
    fn formula_input(role: &str, value: &[u8]) -> Vec<u8> {
        let mut input = DIGEST_DOMAIN.to_vec();
        input.push(u8::try_from(role.len()).expect("short role"));
        input.extend_from_slice(role.as_bytes());
        input.extend_from_slice(&(value.len() as u64).to_be_bytes());
        input.extend_from_slice(value);
        input
    }

    #[test]
    fn the_digest_follows_the_recorded_formula() {
        let key = fixed_key(7);
        let mut mac = Hmac::<Sha256>::new_from_slice(&[7_u8; LEDGER_KEY_BYTES]).expect("any key");
        mac.update(&formula_input("tool_args", b"42"));
        let expected: [u8; 32] = mac.finalize().into_bytes().into();
        assert_eq!(key.digest(role("tool_args"), b"42").as_bytes(), &expected);
    }

    /// Pins the bytes, so a change of the formula fails here first. Both
    /// backends store these bytes, and the keyed chain covers them.
    #[test]
    fn the_digest_bytes_are_pinned() {
        let digest = fixed_key(7).digest(role("tool_args"), b"42");
        assert_eq!(
            digest.to_hex(),
            "ef75e86a1c8c0c3f8288de7b72f72ee6bc93aa7e34143b0f870118a8f6e6cb70"
        );
    }

    #[test]
    fn the_same_key_and_value_give_the_same_digest() {
        let key = LedgerKey::generate();
        assert_eq!(
            key.digest(role("target"), b"v"),
            key.digest(role("target"), b"v")
        );
    }

    #[test]
    fn two_generated_keys_give_unrelated_digests() {
        let first = LedgerKey::generate();
        let second = LedgerKey::generate();
        assert_ne!(
            first.digest(role("target"), b"v"),
            second.digest(role("target"), b"v")
        );
    }

    #[test]
    fn the_role_separates_digests_of_one_value() {
        let key = fixed_key(1);
        assert_ne!(
            key.digest(role("tool_args"), b"v"),
            key.digest(role("tool_result"), b"v")
        );
    }

    #[test]
    fn the_length_prefixes_keep_the_encoding_canonical() {
        let key = fixed_key(1);
        assert_ne!(key.digest(role("ab"), b"c"), key.digest(role("a"), b"bc"));
        assert_ne!(key.digest(role("a"), b""), key.digest(role("a"), b"\0"));
    }

    #[test]
    fn matches_accepts_the_value_and_refuses_another() {
        let key = LedgerKey::generate();
        let digest = key.digest(role("target"), b"alice");
        assert!(key.matches(role("target"), b"alice", &digest));
        assert!(!key.matches(role("target"), b"bob", &digest));
        assert!(!key.matches(role("tool_args"), b"alice", &digest));
    }

    #[test]
    fn the_domain_tags_differ_from_the_audit_chain() {
        let tags = [
            DIGEST_DOMAIN,
            SEAL_DOMAIN,
            crate::audit_chain::CHAIN_DOMAIN,
            crate::audit_chain::CHECKPOINT_DOMAIN,
        ];
        for (index, tag) in tags.iter().enumerate() {
            for other in &tags[index + 1..] {
                assert!(!tag.starts_with(other) && !other.starts_with(tag));
            }
        }
    }

    #[test]
    fn a_role_must_be_short_and_plain() {
        assert_eq!(DigestRole::new(""), Err(LedgerDigestError::RoleLength(0)));
        let long = "a".repeat(MAX_DIGEST_ROLE_BYTES + 1);
        assert_eq!(
            DigestRole::new(&long),
            Err(LedgerDigestError::RoleLength(MAX_DIGEST_ROLE_BYTES + 1))
        );
        let edge = "a".repeat(MAX_DIGEST_ROLE_BYTES);
        assert_eq!(
            DigestRole::new(&edge).map(|r| r.as_str().len()),
            Ok(MAX_DIGEST_ROLE_BYTES)
        );
        for bad in ["Tool", "tool-args", "tool args", "t\u{e9}"] {
            assert_eq!(
                DigestRole::new(bad),
                Err(LedgerDigestError::RoleCharset),
                "{bad}"
            );
        }
        assert_eq!(
            DigestRole::new("tool_args_2").map(|r| r.as_str()),
            Ok("tool_args_2")
        );
    }

    #[test]
    fn a_sealed_key_unseals_to_the_same_key() {
        let root = LedgerRoot::generate();
        let key = LedgerKey::generate();
        let sealed = key.seal(&root, execution(3));
        let stored = SealedLedgerKey::from_bytes(sealed.as_bytes()).expect("32 bytes");
        let unsealed = stored.unseal(&root, execution(3));
        let digest = key.digest(role("target"), b"v");
        assert!(unsealed.matches(role("target"), b"v", &digest));
    }

    #[test]
    fn a_sealed_key_is_not_the_key() {
        let root = LedgerRoot::generate();
        let key = fixed_key(9);
        assert_ne!(
            key.seal(&root, execution(3)).as_bytes(),
            &[9_u8; LEDGER_KEY_BYTES]
        );
    }

    #[test]
    fn the_seal_follows_the_recorded_formula() {
        let root = LedgerRoot::from_bytes(&[5_u8; LEDGER_ROOT_BYTES]).expect("32 bytes");
        let sealed = fixed_key(9).seal(&root, execution(3));
        let mut mac = Hmac::<Sha256>::new_from_slice(&[5_u8; LEDGER_ROOT_BYTES]).expect("any key");
        mac.update(SEAL_DOMAIN);
        mac.update(&[3_u8; 16]);
        let pad: [u8; 32] = mac.finalize().into_bytes().into();
        for (index, byte) in sealed.as_bytes().iter().enumerate() {
            assert_eq!(byte ^ pad[index], 9);
        }
    }

    #[test]
    fn a_wrong_root_or_execution_unseals_an_unrelated_key() {
        let root = LedgerRoot::generate();
        let key = LedgerKey::generate();
        let digest = key.digest(role("target"), b"v");
        let sealed = key.seal(&root, execution(3));
        let other_root = LedgerRoot::generate();
        assert!(
            !sealed
                .unseal(&other_root, execution(3))
                .matches(role("target"), b"v", &digest)
        );
        assert!(
            !sealed
                .unseal(&root, execution(4))
                .matches(role("target"), b"v", &digest)
        );
    }

    #[test]
    fn stored_bytes_must_have_the_exact_length() {
        assert_eq!(
            LedgerRoot::from_bytes(&[0; 31]).err(),
            Some(LedgerDigestError::RootLength(31))
        );
        assert_eq!(
            LedgerRoot::from_bytes(&[0; 33]).err(),
            Some(LedgerDigestError::RootLength(33))
        );
        assert_eq!(
            SealedLedgerKey::from_bytes(&[0; 16]).err(),
            Some(LedgerDigestError::SealedKeyLength(16))
        );
        assert_eq!(
            LedgerDigest::from_bytes(&[]).err(),
            Some(LedgerDigestError::DigestLength(0))
        );
    }

    #[test]
    fn a_digest_round_trips_through_its_bytes_and_hex() {
        let digest = fixed_key(2).digest(role("target"), b"v");
        let stored = LedgerDigest::from_bytes(digest.as_bytes()).expect("32 bytes");
        assert_eq!(stored, digest);
        let hex = digest.to_hex();
        assert_eq!(hex.len(), 64);
        assert!(
            hex.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        assert_eq!(format!("{digest:?}"), format!("LedgerDigest({hex})"));
    }

    #[test]
    fn debug_never_prints_key_or_root_bytes() {
        let key = fixed_key(0xab);
        let root = LedgerRoot::from_bytes(&[0xcd; LEDGER_ROOT_BYTES]).expect("32 bytes");
        let sealed = key.seal(&root, execution(1));
        assert_eq!(format!("{key:?}"), "LedgerKey(<redacted>)");
        assert_eq!(format!("{root:?}"), "LedgerRoot(<redacted>)");
        assert_eq!(format!("{sealed:?}"), "SealedLedgerKey(<sealed>)");
        assert_eq!(format!("{key:#?}"), "LedgerKey(<redacted>)");
    }

    #[test]
    fn the_constant_time_compare_matches_plain_equality() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
        assert!(constant_time_eq(b"", b""));
    }
}
