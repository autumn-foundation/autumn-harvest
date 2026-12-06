//! Publisher signatures for WASM activity modules (issues #1838 and #2867).
//!
//! A content hash proves that stored bytes did not change. It does not prove
//! who published them. A trust policy closes that gap. When a worker has one,
//! it runs a module only if a trusted publisher key signed it.
//!
//! # Schemes
//!
//! Three signature schemes exist. The prefix of the stored string names the
//! scheme.
//!
//! | Scheme | Stored form | Message |
//! |---|---|---|
//! | Ed25519 (issue #1838) | 128 hex characters | v1 |
//! | ML-DSA-87, FIPS 204 | `mldsa87:` then hex | v2 |
//! | Composite | `ed25519+mldsa87:` then Ed25519 hex, `.`, ML-DSA hex | v2 |
//!
//! A composite signature is valid only when both parts verify. Each part
//! needs a trusted key of its own algorithm. ML-DSA resists a quantum
//! attacker. Ed25519 keeps the module safe if ML-DSA ever breaks.
//!
//! # What a signature covers
//!
//! The v1 message is [`SIGNATURE_DOMAIN`], then the activity name, then the
//! module hash. The v2 message is [`SIGNATURE_DOMAIN_V2`], then the scheme
//! tag, then the activity name, then the module hash. Each part after the
//! domain has a big-endian `u32` length prefix.
//!
//! The name is in the message, so a signed module cannot move to another
//! activity. The two domains differ, so a v1 signature cannot pass as a v2
//! signature. The v2 message holds the scheme tag. So the Ed25519 part of a
//! composite signature does not verify as a v1 signature, and its ML-DSA
//! part does not verify as a plain `mldsa87` signature. Nobody can strip a
//! composite signature down to one of its parts.
//!
//! # Requirements
//!
//! A [`SignatureRequirement`] names the schemes that a policy accepts. The
//! default accepts every scheme, so each Ed25519 signature keeps verifying.
//! An operator can require ML-DSA, or require the composite scheme.
//!
//! # Where the check runs
//!
//! [`crate::wasm_store::publish_signed_wasm_module`] checks the signature
//! before it writes. [`crate::wasm_store::resolve_wasm_dispatch`] checks it
//! again before each run. The second check catches a module that reached the
//! table some other way, for example a direct SQL write.
//!
//! Workers hold only public keys. A stolen worker config or database
//! credential therefore cannot sign a module.

mod ml_dsa;

use ed25519_dalek::Signature;
pub use ed25519_dalek::{SigningKey, VerifyingKey};
pub use ml_dsa::{
    ML_DSA_87_PUBLIC_KEY_LEN, ML_DSA_87_SEED_LEN, ML_DSA_87_SIGNATURE_LEN, MlDsaKeyError,
    MlDsaSigningKey,
};

use crate::wasm_activities::WasmModuleStore;
use ml_dsa::MlDsaVerifyingKey;

/// Domain separator of v1 messages. Only Ed25519 signs a v1 message.
pub const SIGNATURE_DOMAIN: &[u8] = b"harvest-wasm-module-v1";

/// Domain separator of v2 messages (issue #2867).
pub const SIGNATURE_DOMAIN_V2: &[u8] = b"harvest-wasm-module-v2";

/// The prefix of an ML-DSA-87 signature.
const ML_DSA_PREFIX: &str = "mldsa87:";

/// The prefix of a composite signature.
const COMPOSITE_PREFIX: &str = "ed25519+mldsa87:";

/// A signature scheme of a WASM module.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SignatureScheme {
    /// Ed25519 over the v1 message (issue #1838).
    Ed25519,
    /// ML-DSA-87 over the v2 message.
    MlDsa87,
    /// Ed25519 and ML-DSA-87, both over the v2 message.
    Ed25519MlDsa87,
}

impl SignatureScheme {
    /// The tag of the scheme in a v2 message and in the stored prefix.
    #[must_use]
    pub const fn tag(self) -> &'static str {
        match self {
            Self::Ed25519 => "ed25519",
            Self::MlDsa87 => "mldsa87",
            Self::Ed25519MlDsa87 => "ed25519+mldsa87",
        }
    }
}

impl std::fmt::Display for SignatureScheme {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.tag())
    }
}

/// The schemes that a trust policy accepts (issue #2867).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SignatureRequirement {
    /// Accept every scheme. Ed25519 signatures keep verifying.
    #[default]
    Any,
    /// Accept a scheme with an ML-DSA part: ML-DSA-87 or the composite.
    MlDsa,
    /// Accept only the composite scheme.
    Composite,
}

impl SignatureRequirement {
    /// `true` when this requirement accepts `scheme`.
    #[must_use]
    pub const fn accepts(self, scheme: SignatureScheme) -> bool {
        match self {
            Self::Any => true,
            Self::MlDsa => !matches!(scheme, SignatureScheme::Ed25519),
            Self::Composite => matches!(scheme, SignatureScheme::Ed25519MlDsa87),
        }
    }

    /// The name of the requirement in config and in errors.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Any => "any",
            Self::MlDsa => "ml-dsa",
            Self::Composite => "composite",
        }
    }
}

impl std::fmt::Display for SignatureRequirement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a module signature was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WasmSignatureError {
    /// The module has no signature.
    #[error("the wasm module has no publisher signature")]
    Missing,
    /// The signature has no known form.
    #[error("the wasm module signature has no known form")]
    Malformed,
    /// The policy does not accept the scheme of the signature.
    #[error("the trust policy requires {requirement} and refuses an {scheme} signature")]
    SchemeRefused {
        /// The scheme of the signature.
        scheme: SignatureScheme,
        /// The requirement of the policy.
        requirement: SignatureRequirement,
    },
    /// No trusted key verifies the signature.
    #[error("no trusted publisher key verifies the wasm module signature")]
    Untrusted,
}

/// A configured public key is not a valid Ed25519 point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("trusted publisher key {index} is not a valid ed25519 public key")]
pub struct InvalidPublicKey {
    /// Position of the key in the configured list.
    pub index: usize,
}

/// A trust policy config is not valid (issue #2867).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WasmTrustPolicyError {
    /// An Ed25519 key is not a valid curve point.
    #[error(transparent)]
    InvalidEd25519Key(#[from] InvalidPublicKey),
    /// An ML-DSA key is not a raw 2592-byte ML-DSA-87 public key.
    #[error("trusted publisher key {index} is not a valid ml-dsa-87 public key")]
    InvalidMlDsaKey {
        /// Position of the key in the configured ML-DSA list.
        index: usize,
    },
    /// The requirement accepts no scheme that the keys can verify.
    #[error("the {requirement} requirement needs a trusted key of each of its algorithms")]
    RequirementUnmet {
        /// The requirement of the config.
        requirement: SignatureRequirement,
    },
}

/// The keys and the requirement of a trust policy, before validation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WasmTrustConfig {
    /// Raw 32-byte Ed25519 public keys.
    pub ed25519_keys: Vec<[u8; 32]>,
    /// Raw 2592-byte ML-DSA-87 public keys.
    pub ml_dsa_keys: Vec<Vec<u8>>,
    /// The schemes that the policy accepts.
    pub requirement: SignatureRequirement,
}

impl WasmTrustConfig {
    /// `true` when the config trusts no key and accepts every scheme.
    ///
    /// Such a config turns the signature check off.
    #[must_use]
    pub fn is_unset(&self) -> bool {
        self.ed25519_keys.is_empty()
            && self.ml_dsa_keys.is_empty()
            && self.requirement == SignatureRequirement::Any
    }
}

/// The v2 bytes that a publisher signs for `scheme`, `activity_name` and
/// `hash`.
#[must_use]
pub fn signing_message_v2(scheme: SignatureScheme, activity_name: &str, hash: &str) -> Vec<u8> {
    framed(SIGNATURE_DOMAIN_V2, &[scheme.tag(), activity_name, hash])
}

/// The v1 bytes a publisher signs for `activity_name` and `hash`.
#[must_use]
pub fn signing_message(activity_name: &str, hash: &str) -> Vec<u8> {
    framed(SIGNATURE_DOMAIN, &[activity_name, hash])
}

/// `domain`, then each part with a big-endian `u32` length prefix.
fn framed(domain: &[u8], parts: &[&str]) -> Vec<u8> {
    let len: usize = parts.iter().map(|part| part.len() + 4).sum();
    let mut message = Vec::with_capacity(domain.len() + len);
    message.extend_from_slice(domain);
    for part in parts {
        // A name or hash longer than 4 GiB cannot reach the module table.
        let len = u32::try_from(part.len()).unwrap_or(u32::MAX);
        message.extend_from_slice(&len.to_be_bytes());
        message.extend_from_slice(part.as_bytes());
    }
    message
}

/// Lowercase hex of `bytes`.
fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}

/// Decode exactly `len` bytes of hex. Any other input is `None`.
fn decode_hex(hex: &str, len: usize) -> Option<Vec<u8>> {
    let digits = hex.as_bytes();
    if digits.len() != len * 2 {
        return None;
    }
    let nibble = |digit: u8| {
        char::from(digit)
            .to_digit(16)
            .and_then(|n| u8::try_from(n).ok())
    };
    digits
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| Some((nibble(pair[0])? << 4) | nibble(pair[1])?))
        .collect()
}

/// Sign the module `bytes` for `activity_name` with Ed25519. Returns
/// lowercase hex.
///
/// A publisher runs this offline, with a key the workers never hold.
#[must_use]
pub fn sign_wasm_module(key: &SigningKey, activity_name: &str, bytes: &[u8]) -> String {
    use ed25519_dalek::Signer as _;

    let hash = WasmModuleStore::compute_hash(bytes);
    encode_hex(&key.sign(&signing_message(activity_name, &hash)).to_bytes())
}

/// Sign the module `bytes` for `activity_name` with ML-DSA-87 (issue
/// #2867). Returns `mldsa87:` then lowercase hex.
///
/// # Errors
/// Returns [`MlDsaKeyError::Sign`] when the backend fails to sign.
pub fn sign_wasm_module_ml_dsa(
    key: &MlDsaSigningKey,
    activity_name: &str,
    bytes: &[u8],
) -> Result<String, MlDsaKeyError> {
    let hash = WasmModuleStore::compute_hash(bytes);
    let message = signing_message_v2(SignatureScheme::MlDsa87, activity_name, &hash);
    Ok(format!(
        "{ML_DSA_PREFIX}{}",
        encode_hex(&key.sign(&message)?)
    ))
}

/// Sign the module `bytes` for `activity_name` with both Ed25519 and
/// ML-DSA-87 (issue #2867).
///
/// Returns `ed25519+mldsa87:`, the Ed25519 hex, `.`, then the ML-DSA hex.
///
/// # Errors
/// Returns [`MlDsaKeyError::Sign`] when the backend fails to sign.
pub fn sign_wasm_module_composite(
    ed25519: &SigningKey,
    ml_dsa: &MlDsaSigningKey,
    activity_name: &str,
    bytes: &[u8],
) -> Result<String, MlDsaKeyError> {
    use ed25519_dalek::Signer as _;

    let hash = WasmModuleStore::compute_hash(bytes);
    let message = signing_message_v2(SignatureScheme::Ed25519MlDsa87, activity_name, &hash);
    let classical = ed25519.sign(&message).to_bytes();
    let quantum = ml_dsa.sign(&message)?;
    Ok(format!(
        "{COMPOSITE_PREFIX}{}.{}",
        encode_hex(&classical),
        encode_hex(&quantum)
    ))
}

/// A decoded signature.
enum Decoded {
    Ed25519(Signature),
    MlDsa87(Vec<u8>),
    Composite(Signature, Vec<u8>),
}

impl Decoded {
    /// Decode a stored signature. Returns `None` for an unknown form.
    fn parse(text: &str) -> Option<Self> {
        let ed25519 = |hex: &str| {
            decode_hex(hex, Signature::BYTE_SIZE)
                .and_then(|bytes| Signature::from_slice(&bytes).ok())
        };
        let ml_dsa = |hex: &str| decode_hex(hex, ML_DSA_87_SIGNATURE_LEN);
        if let Some(rest) = text.strip_prefix(COMPOSITE_PREFIX) {
            let (classical, quantum) = rest.split_once('.')?;
            Some(Self::Composite(ed25519(classical)?, ml_dsa(quantum)?))
        } else if let Some(rest) = text.strip_prefix(ML_DSA_PREFIX) {
            ml_dsa(rest).map(Self::MlDsa87)
        } else {
            ed25519(text).map(Self::Ed25519)
        }
    }

    const fn scheme(&self) -> SignatureScheme {
        match self {
            Self::Ed25519(_) => SignatureScheme::Ed25519,
            Self::MlDsa87(_) => SignatureScheme::MlDsa87,
            Self::Composite(..) => SignatureScheme::Ed25519MlDsa87,
        }
    }
}

/// The scheme of a stored signature. `None` for an unknown form.
#[must_use]
pub fn signature_scheme(signature: &str) -> Option<SignatureScheme> {
    Decoded::parse(signature).as_ref().map(Decoded::scheme)
}

/// The publisher keys a worker trusts, and the schemes it accepts.
#[derive(Debug, Clone, Default)]
pub struct WasmTrustPolicy {
    keys: Vec<VerifyingKey>,
    ml_dsa_keys: Vec<MlDsaVerifyingKey>,
    requirement: SignatureRequirement,
}

impl WasmTrustPolicy {
    /// Build a policy from raw 32-byte Ed25519 public keys. It accepts every
    /// scheme.
    ///
    /// # Errors
    /// Returns [`InvalidPublicKey`] for the first key that is not a valid
    /// curve point.
    pub fn from_public_keys(keys: &[[u8; 32]]) -> Result<Self, InvalidPublicKey> {
        let keys = keys
            .iter()
            .enumerate()
            .map(|(index, key)| {
                VerifyingKey::from_bytes(key).map_err(|_| InvalidPublicKey { index })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            keys,
            ..Self::default()
        })
    }

    /// Build a policy from `config` (issue #2867).
    ///
    /// # Errors
    /// Returns the first invalid key. Also refuses a requirement that no
    /// trusted key can meet: `ml-dsa` needs an ML-DSA key, and `composite`
    /// needs a key of each algorithm.
    pub fn from_config(config: &WasmTrustConfig) -> Result<Self, WasmTrustPolicyError> {
        let mut policy = Self::from_public_keys(&config.ed25519_keys)?;
        policy.ml_dsa_keys = config
            .ml_dsa_keys
            .iter()
            .enumerate()
            .map(|(index, key)| {
                MlDsaVerifyingKey::from_bytes(key)
                    .ok_or(WasmTrustPolicyError::InvalidMlDsaKey { index })
            })
            .collect::<Result<Vec<_>, _>>()?;
        policy.requirement = config.requirement;
        let unmet = match config.requirement {
            SignatureRequirement::Any => false,
            SignatureRequirement::MlDsa => policy.ml_dsa_keys.is_empty(),
            SignatureRequirement::Composite => {
                policy.ml_dsa_keys.is_empty() || policy.keys.is_empty()
            }
        };
        if unmet {
            return Err(WasmTrustPolicyError::RequirementUnmet {
                requirement: config.requirement,
            });
        }
        Ok(policy)
    }

    /// The number of trusted keys, of both algorithms.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.keys.len() + self.ml_dsa_keys.len()
    }

    /// `true` when the policy trusts no key.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The schemes that the policy accepts.
    #[must_use]
    pub const fn requirement(&self) -> SignatureRequirement {
        self.requirement
    }

    /// Check `signature` for the module `hash` bound to `activity_name`.
    ///
    /// # Errors
    /// Returns the reason the signature is refused.
    pub fn verify(
        &self,
        activity_name: &str,
        hash: &str,
        signature: Option<&str>,
    ) -> Result<(), WasmSignatureError> {
        let signature = signature.ok_or(WasmSignatureError::Missing)?;
        let decoded = Decoded::parse(signature).ok_or(WasmSignatureError::Malformed)?;
        let scheme = decoded.scheme();
        if !self.requirement.accepts(scheme) {
            return Err(WasmSignatureError::SchemeRefused {
                scheme,
                requirement: self.requirement,
            });
        }
        let trusted = match &decoded {
            Decoded::Ed25519(signature) => {
                self.ed25519_verifies(&signing_message(activity_name, hash), signature)
            }
            Decoded::MlDsa87(signature) => {
                let message = signing_message_v2(scheme, activity_name, hash);
                self.ml_dsa_verifies(&message, signature)
            }
            Decoded::Composite(classical, quantum) => {
                let message = signing_message_v2(scheme, activity_name, hash);
                self.ed25519_verifies(&message, classical)
                    && self.ml_dsa_verifies(&message, quantum)
            }
        };
        if trusted {
            Ok(())
        } else {
            Err(WasmSignatureError::Untrusted)
        }
    }

    /// `true` when a trusted Ed25519 key verifies `signature`.
    fn ed25519_verifies(&self, message: &[u8], signature: &Signature) -> bool {
        // `verify_strict` also refuses weak keys and malleable signatures.
        self.keys
            .iter()
            .any(|key| key.verify_strict(message, signature).is_ok())
    }

    /// `true` when a trusted ML-DSA key verifies `signature`.
    fn ml_dsa_verifies(&self, message: &[u8], signature: &[u8]) -> bool {
        self.ml_dsa_keys
            .iter()
            .any(|key| key.verifies(message, signature))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BYTES: &[u8] = b"\0asm\x01\0\0\0";

    fn publisher(seed: u8) -> SigningKey {
        SigningKey::from_bytes(&[seed; 32])
    }

    fn policy(seeds: &[u8]) -> WasmTrustPolicy {
        let keys: Vec<[u8; 32]> = seeds
            .iter()
            .map(|&s| publisher(s).verifying_key().to_bytes())
            .collect();
        WasmTrustPolicy::from_public_keys(&keys).unwrap()
    }

    fn hash() -> String {
        WasmModuleStore::compute_hash(BYTES)
    }

    #[test]
    fn the_message_is_domain_then_length_prefixed_name_and_hash() {
        let message = signing_message("echo", "ab");
        let mut expected = SIGNATURE_DOMAIN.to_vec();
        expected.extend_from_slice(&[0, 0, 0, 4]);
        expected.extend_from_slice(b"echo");
        expected.extend_from_slice(&[0, 0, 0, 2]);
        expected.extend_from_slice(b"ab");
        assert_eq!(message, expected);
    }

    #[test]
    fn a_signature_is_128_lowercase_hex_characters() {
        let signature = sign_wasm_module(&publisher(1), "echo", BYTES);
        assert_eq!(signature.len(), 128);
        assert!(
            signature
                .chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
    }

    #[test]
    fn a_trusted_signature_verifies() {
        let signature = sign_wasm_module(&publisher(1), "echo", BYTES);
        assert_eq!(
            policy(&[1]).verify("echo", &hash(), Some(&signature)),
            Ok(())
        );
    }

    #[test]
    fn any_trusted_key_may_sign() {
        let signature = sign_wasm_module(&publisher(2), "echo", BYTES);
        assert_eq!(
            policy(&[1, 2]).verify("echo", &hash(), Some(&signature)),
            Ok(())
        );
    }

    #[test]
    fn an_untrusted_key_is_refused() {
        let signature = sign_wasm_module(&publisher(3), "echo", BYTES);
        assert_eq!(
            policy(&[1]).verify("echo", &hash(), Some(&signature)),
            Err(WasmSignatureError::Untrusted)
        );
    }

    #[test]
    fn a_signature_cannot_move_to_another_activity() {
        let signature = sign_wasm_module(&publisher(1), "echo", BYTES);
        assert_eq!(
            policy(&[1]).verify("shell", &hash(), Some(&signature)),
            Err(WasmSignatureError::Untrusted)
        );
    }

    #[test]
    fn a_signature_cannot_cover_other_bytes() {
        let signature = sign_wasm_module(&publisher(1), "echo", BYTES);
        let other = WasmModuleStore::compute_hash(b"other");
        assert_eq!(
            policy(&[1]).verify("echo", &other, Some(&signature)),
            Err(WasmSignatureError::Untrusted)
        );
    }

    #[test]
    fn a_missing_signature_is_refused() {
        assert_eq!(
            policy(&[1]).verify("echo", &hash(), None),
            Err(WasmSignatureError::Missing)
        );
    }

    #[test]
    fn a_malformed_signature_is_refused() {
        let signed = sign_wasm_module(&publisher(1), "echo", BYTES);
        let signed_with_plus = format!("+{}", &signed[1..]);
        for bad in [
            "",
            "zz",
            &"a".repeat(127),
            &"g".repeat(128),
            &signed_with_plus,
        ] {
            assert_eq!(
                policy(&[1]).verify("echo", &hash(), Some(bad)),
                Err(WasmSignatureError::Malformed),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn an_empty_policy_trusts_nothing() {
        let signature = sign_wasm_module(&publisher(1), "echo", BYTES);
        let empty = WasmTrustPolicy::default();
        assert!(empty.is_empty());
        assert_eq!(
            empty.verify("echo", &hash(), Some(&signature)),
            Err(WasmSignatureError::Untrusted)
        );
    }

    #[test]
    fn an_invalid_public_key_is_refused() {
        // About half of all 32-byte strings are not a curve point.
        let bad = (0_u8..=255)
            .map(|b| [b; 32])
            .find(|k| VerifyingKey::from_bytes(k).is_err())
            .unwrap();
        let good = publisher(1).verifying_key().to_bytes();
        assert_eq!(
            WasmTrustPolicy::from_public_keys(&[good, bad]).err(),
            Some(InvalidPublicKey { index: 1 })
        );
        assert_eq!(policy(&[1, 2]).len(), 2);
    }

    fn ml_publisher(seed: u8) -> MlDsaSigningKey {
        MlDsaSigningKey::from_seed(&[seed; 32]).unwrap()
    }

    fn pq_policy(ed: &[u8], ml: &[u8], requirement: SignatureRequirement) -> WasmTrustPolicy {
        WasmTrustPolicy::from_config(&WasmTrustConfig {
            ed25519_keys: ed
                .iter()
                .map(|&s| publisher(s).verifying_key().to_bytes())
                .collect(),
            ml_dsa_keys: ml
                .iter()
                .map(|&s| ml_publisher(s).public_key_bytes())
                .collect(),
            requirement,
        })
        .unwrap()
    }

    fn ml_signed(seed: u8, name: &str) -> String {
        sign_wasm_module_ml_dsa(&ml_publisher(seed), name, BYTES).unwrap()
    }

    fn composite_signed(ed: u8, ml: u8, name: &str) -> String {
        sign_wasm_module_composite(&publisher(ed), &ml_publisher(ml), name, BYTES).unwrap()
    }

    #[test]
    fn the_v2_message_holds_the_scheme_tag() {
        let message = signing_message_v2(SignatureScheme::MlDsa87, "echo", "ab");
        let mut expected = SIGNATURE_DOMAIN_V2.to_vec();
        expected.extend_from_slice(&[0, 0, 0, 7]);
        expected.extend_from_slice(b"mldsa87");
        expected.extend_from_slice(&[0, 0, 0, 4]);
        expected.extend_from_slice(b"echo");
        expected.extend_from_slice(&[0, 0, 0, 2]);
        expected.extend_from_slice(b"ab");
        assert_eq!(message, expected);
        assert_ne!(SIGNATURE_DOMAIN, SIGNATURE_DOMAIN_V2);
    }

    #[test]
    fn an_ml_dsa_signature_has_its_prefix_and_verifies() {
        let signature = ml_signed(1, "echo");
        assert!(signature.starts_with("mldsa87:"));
        assert_eq!(signature.len(), 8 + ML_DSA_87_SIGNATURE_LEN * 2);
        assert_eq!(signature_scheme(&signature), Some(SignatureScheme::MlDsa87));
        let any = pq_policy(&[], &[1], SignatureRequirement::Any);
        assert_eq!(any.verify("echo", &hash(), Some(&signature)), Ok(()));
        let ml = pq_policy(&[], &[1], SignatureRequirement::MlDsa);
        assert_eq!(ml.verify("echo", &hash(), Some(&signature)), Ok(()));
    }

    #[test]
    fn an_ml_dsa_signature_from_an_untrusted_key_is_refused() {
        let signature = ml_signed(2, "echo");
        let policy = pq_policy(&[1], &[1], SignatureRequirement::Any);
        assert_eq!(
            policy.verify("echo", &hash(), Some(&signature)),
            Err(WasmSignatureError::Untrusted)
        );
    }

    #[test]
    fn requiring_ml_dsa_refuses_an_ed25519_only_module() {
        let signature = sign_wasm_module(&publisher(1), "echo", BYTES);
        let policy = pq_policy(&[1], &[1], SignatureRequirement::MlDsa);
        assert_eq!(
            policy.verify("echo", &hash(), Some(&signature)),
            Err(WasmSignatureError::SchemeRefused {
                scheme: SignatureScheme::Ed25519,
                requirement: SignatureRequirement::MlDsa,
            })
        );
    }

    #[test]
    fn requiring_the_composite_refuses_each_single_scheme() {
        let policy = pq_policy(&[1], &[1], SignatureRequirement::Composite);
        for (signature, scheme) in [
            (
                sign_wasm_module(&publisher(1), "echo", BYTES),
                SignatureScheme::Ed25519,
            ),
            (ml_signed(1, "echo"), SignatureScheme::MlDsa87),
        ] {
            assert_eq!(
                policy.verify("echo", &hash(), Some(&signature)),
                Err(WasmSignatureError::SchemeRefused {
                    scheme,
                    requirement: SignatureRequirement::Composite,
                })
            );
        }
        let composite = composite_signed(1, 1, "echo");
        assert_eq!(policy.verify("echo", &hash(), Some(&composite)), Ok(()));
    }

    #[test]
    fn a_composite_needs_both_parts_trusted() {
        for requirement in [
            SignatureRequirement::Any,
            SignatureRequirement::MlDsa,
            SignatureRequirement::Composite,
        ] {
            let policy = pq_policy(&[1], &[1], requirement);
            for signature in [
                composite_signed(2, 1, "echo"),
                composite_signed(1, 2, "echo"),
            ] {
                assert_eq!(
                    policy.verify("echo", &hash(), Some(&signature)),
                    Err(WasmSignatureError::Untrusted),
                    "{requirement}"
                );
            }
        }
    }

    #[test]
    fn a_composite_cannot_be_stripped_to_one_part() {
        let composite = composite_signed(1, 1, "echo");
        let rest = composite.strip_prefix("ed25519+mldsa87:").unwrap();
        let (classical, quantum) = rest.split_once('.').unwrap();
        let policy = pq_policy(&[1], &[1], SignatureRequirement::Any);
        assert_eq!(
            policy.verify("echo", &hash(), Some(classical)),
            Err(WasmSignatureError::Untrusted)
        );
        assert_eq!(
            policy.verify("echo", &hash(), Some(&format!("mldsa87:{quantum}"))),
            Err(WasmSignatureError::Untrusted)
        );
    }

    #[test]
    fn a_v1_signature_cannot_pass_as_a_composite_part() {
        let v1 = sign_wasm_module(&publisher(1), "echo", BYTES);
        let quantum = ml_signed(1, "echo");
        let quantum = quantum.strip_prefix("mldsa87:").unwrap();
        let forged = format!("ed25519+mldsa87:{v1}.{quantum}");
        let policy = pq_policy(&[1], &[1], SignatureRequirement::Composite);
        assert_eq!(
            policy.verify("echo", &hash(), Some(&forged)),
            Err(WasmSignatureError::Untrusted)
        );
    }

    #[test]
    fn a_malformed_post_quantum_signature_is_refused() {
        let ml = ml_signed(1, "echo");
        let composite = composite_signed(1, 1, "echo");
        let policy = pq_policy(&[1], &[1], SignatureRequirement::Any);
        for bad in [
            "mldsa87:".to_owned(),
            ml[..ml.len() - 2].to_owned(),
            format!("{ml}00"),
            ml.replace("mldsa87:", "MLDSA87:"),
            composite.replace('.', ""),
            format!("{composite}.00"),
            composite.replacen("ed25519+mldsa87:", "mldsa87+ed25519:", 1),
        ] {
            assert_eq!(
                policy.verify("echo", &hash(), Some(&bad)),
                Err(WasmSignatureError::Malformed),
                "{}",
                &bad[..bad.len().min(24)]
            );
            assert_eq!(signature_scheme(&bad), None);
        }
    }

    #[test]
    fn a_config_refuses_bad_keys_and_unmet_requirements() {
        let ml = ml_publisher(1).public_key_bytes();
        let config = |ml_dsa_keys: Vec<Vec<u8>>, ed: &[u8], requirement| WasmTrustConfig {
            ed25519_keys: ed
                .iter()
                .map(|&s| publisher(s).verifying_key().to_bytes())
                .collect(),
            ml_dsa_keys,
            requirement,
        };
        let short = config(
            vec![ml.clone(), ml[1..].to_vec()],
            &[],
            SignatureRequirement::Any,
        );
        assert_eq!(
            WasmTrustPolicy::from_config(&short).err(),
            Some(WasmTrustPolicyError::InvalidMlDsaKey { index: 1 })
        );
        for (ml_dsa_keys, ed, requirement) in [
            (vec![], &[1_u8][..], SignatureRequirement::MlDsa),
            (vec![ml.clone()], &[][..], SignatureRequirement::Composite),
            (vec![], &[1_u8][..], SignatureRequirement::Composite),
        ] {
            assert_eq!(
                WasmTrustPolicy::from_config(&config(ml_dsa_keys, ed, requirement)).err(),
                Some(WasmTrustPolicyError::RequirementUnmet { requirement })
            );
        }
        let policy =
            WasmTrustPolicy::from_config(&config(vec![ml], &[1], SignatureRequirement::MlDsa))
                .unwrap();
        assert_eq!(policy.len(), 2);
        assert_eq!(policy.requirement(), SignatureRequirement::MlDsa);
        assert!(WasmTrustConfig::default().is_unset());
        assert!(!config(vec![], &[], SignatureRequirement::MlDsa).is_unset());
    }

    #[test]
    fn the_default_policy_keeps_ed25519_signatures_valid() {
        let signature = sign_wasm_module(&publisher(1), "echo", BYTES);
        let policy = pq_policy(&[1], &[1], SignatureRequirement::default());
        assert_eq!(policy.verify("echo", &hash(), Some(&signature)), Ok(()));
        assert_eq!(signature_scheme(&signature), Some(SignatureScheme::Ed25519));
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(24))]

        /// A signature over one activity name never verifies for another,
        /// whatever its scheme.
        #[test]
        fn a_signature_never_verifies_for_another_activity(
            signed in "[a-z0-9_.:+-]{0,24}",
            other in "[a-z0-9_.:+-]{0,24}",
        ) {
            proptest::prop_assume!(signed != other);
            let policy = pq_policy(&[1], &[1], SignatureRequirement::Any);
            for signature in [
                sign_wasm_module(&publisher(1), &signed, BYTES),
                ml_signed(1, &signed),
                composite_signed(1, 1, &signed),
            ] {
                proptest::prop_assert_eq!(policy.verify(&signed, &hash(), Some(&signature)), Ok(()));
                proptest::prop_assert_eq!(
                    policy.verify(&other, &hash(), Some(&signature)),
                    Err(WasmSignatureError::Untrusted)
                );
            }
        }
    }
}
