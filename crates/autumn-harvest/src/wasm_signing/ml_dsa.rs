//! ML-DSA-87 (FIPS 204) keys for WASM module signatures (issue #2867).
//!
//! The keys come from `aws-lc-rs`, the audited backend that `pq_tls` also
//! uses. A publisher keeps a 32-byte seed. The seed derives the whole key
//! pair, so the seed is the only secret to store.

use aws_lc_rs::signature::{
    KeyPair as _, ML_DSA_87, ML_DSA_87_SIGNING, ParsedPublicKey, PqdsaKeyPair,
};

/// The length of an ML-DSA-87 public key, in bytes.
pub const ML_DSA_87_PUBLIC_KEY_LEN: usize = 2592;

/// The length of an ML-DSA-87 signature, in bytes.
pub const ML_DSA_87_SIGNATURE_LEN: usize = 4627;

/// The length of an ML-DSA-87 seed, in bytes.
pub const ML_DSA_87_SEED_LEN: usize = 32;

/// An ML-DSA key operation failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MlDsaKeyError {
    /// The random number generator failed.
    #[error("the random number generator failed to make an ml-dsa seed")]
    Random,
    /// The backend refused the seed.
    #[error("the ml-dsa-87 seed is not valid")]
    Seed,
    /// The backend failed to sign.
    #[error("the ml-dsa-87 signature operation failed")]
    Sign,
}

/// An ML-DSA-87 publisher key.
///
/// A publisher holds it offline. Workers hold only the public key.
#[derive(Debug)]
pub struct MlDsaSigningKey {
    pair: PqdsaKeyPair,
}

impl MlDsaSigningKey {
    /// Make a new random 32-byte seed.
    ///
    /// # Errors
    /// Returns [`MlDsaKeyError::Random`] when the system random source fails.
    pub fn generate_seed() -> Result<[u8; ML_DSA_87_SEED_LEN], MlDsaKeyError> {
        let mut seed = [0_u8; ML_DSA_87_SEED_LEN];
        aws_lc_rs::rand::fill(&mut seed).map_err(|_| MlDsaKeyError::Random)?;
        Ok(seed)
    }

    /// Derive the key pair from `seed`.
    ///
    /// # Errors
    /// Returns [`MlDsaKeyError::Seed`] when the backend refuses the seed.
    pub fn from_seed(seed: &[u8; ML_DSA_87_SEED_LEN]) -> Result<Self, MlDsaKeyError> {
        PqdsaKeyPair::from_seed(&ML_DSA_87_SIGNING, seed)
            .map(|pair| Self { pair })
            .map_err(|_| MlDsaKeyError::Seed)
    }

    /// The raw public key. A worker trusts these bytes.
    #[must_use]
    pub fn public_key_bytes(&self) -> Vec<u8> {
        self.pair.public_key().as_ref().to_vec()
    }

    /// Sign `message`.
    pub(super) fn sign(&self, message: &[u8]) -> Result<Vec<u8>, MlDsaKeyError> {
        let mut signature = vec![0_u8; ML_DSA_87_SIGNATURE_LEN];
        let written = self
            .pair
            .sign(message, &mut signature)
            .map_err(|_| MlDsaKeyError::Sign)?;
        signature.truncate(written);
        Ok(signature)
    }
}

/// A trusted ML-DSA-87 public key.
#[derive(Clone)]
pub(super) struct MlDsaVerifyingKey {
    key: ParsedPublicKey,
}

impl std::fmt::Debug for MlDsaVerifyingKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MlDsaVerifyingKey").finish_non_exhaustive()
    }
}

impl MlDsaVerifyingKey {
    /// Parse a raw 2592-byte public key. Any other length is refused.
    pub(super) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != ML_DSA_87_PUBLIC_KEY_LEN {
            return None;
        }
        ParsedPublicKey::new(&ML_DSA_87, bytes)
            .ok()
            .map(|key| Self { key })
    }

    /// `true` when `signature` is valid for `message` under this key.
    pub(super) fn verifies(&self, message: &[u8], signature: &[u8]) -> bool {
        self.key.verify_sig(message, signature).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sizes_match_fips_204() {
        assert_eq!(ML_DSA_87_SIGNING.public_key_len(), ML_DSA_87_PUBLIC_KEY_LEN);
        assert_eq!(ML_DSA_87_SIGNING.signature_len(), ML_DSA_87_SIGNATURE_LEN);
        assert_eq!(ML_DSA_87_SIGNING.seed_len(), ML_DSA_87_SEED_LEN);
    }

    #[test]
    fn one_seed_gives_one_public_key() {
        let a = MlDsaSigningKey::from_seed(&[7; 32]).unwrap();
        let b = MlDsaSigningKey::from_seed(&[7; 32]).unwrap();
        let c = MlDsaSigningKey::from_seed(&[8; 32]).unwrap();
        assert_eq!(a.public_key_bytes(), b.public_key_bytes());
        assert_ne!(a.public_key_bytes(), c.public_key_bytes());
        assert_eq!(a.public_key_bytes().len(), ML_DSA_87_PUBLIC_KEY_LEN);
    }

    #[test]
    fn a_generated_seed_is_random() {
        let a = MlDsaSigningKey::generate_seed().unwrap();
        let b = MlDsaSigningKey::generate_seed().unwrap();
        assert_ne!(a, b);
    }

    #[test]
    fn a_signature_verifies_only_its_message() {
        let key = MlDsaSigningKey::from_seed(&[7; 32]).unwrap();
        let public = MlDsaVerifyingKey::from_bytes(&key.public_key_bytes()).unwrap();
        let signature = key.sign(b"module").unwrap();
        assert_eq!(signature.len(), ML_DSA_87_SIGNATURE_LEN);
        assert!(public.verifies(b"module", &signature));
        assert!(!public.verifies(b"other", &signature));
    }

    #[test]
    fn a_public_key_of_the_wrong_length_is_refused() {
        let key = MlDsaSigningKey::from_seed(&[7; 32])
            .unwrap()
            .public_key_bytes();
        assert!(MlDsaVerifyingKey::from_bytes(&key[1..]).is_none());
        assert!(MlDsaVerifyingKey::from_bytes(&[0; 32]).is_none());
        assert!(format!("{:?}", MlDsaVerifyingKey::from_bytes(&key).unwrap()).contains("MlDsa"));
    }
}
