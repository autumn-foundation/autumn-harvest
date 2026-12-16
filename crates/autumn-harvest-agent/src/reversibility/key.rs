//! The effect keys of a call (issue #3035).
//!
//! A key names one purpose of one call: the forward call, its compensation
//! or a fencing write. Section 5.3 of
//! `docs/design/DESIGN-2972-3-compensation.md` holds the rules.
//!
//! The key is a purpose prefix and the hex SHA-256 of the
//! [`key_preimage`]. It has [`EFFECT_KEY_LEN`] ASCII characters, so it fits
//! an `Idempotency-Key` header and an object name. The preimage is
//! injective, and Verus proves it (V17). The hash adds collision resistance
//! only.
//!
//! The key reads only the run id, the step and the call id. So it stays the
//! same across the workspace re-run and the authorization re-run, which
//! each schedule a new activity under a new engine key.

use std::fmt::Write as _;

use sha2::{Digest as _, Sha256};

use super::kernel::{KeyPurpose, key_preimage};

/// The prefix of a forward key.
pub const FORWARD_KEY_PREFIX: &str = "ah1f-";

/// The prefix of an undo key.
pub const UNDO_KEY_PREFIX: &str = "ah1u-";

/// The prefix of a fence key.
pub const FENCE_KEY_PREFIX: &str = "ah1x-";

/// The length of every effect key: a prefix of five characters and 64 hex
/// digits.
pub const EFFECT_KEY_LEN: usize = 69;

/// The prefix of a key of `purpose`.
#[must_use]
pub const fn key_prefix(purpose: KeyPurpose) -> &'static str {
    match purpose {
        KeyPurpose::Forward => FORWARD_KEY_PREFIX,
        KeyPurpose::Undo => UNDO_KEY_PREFIX,
        KeyPurpose::Fence => FENCE_KEY_PREFIX,
    }
}

/// The key of `purpose` for the call `call_id` at `step` of `run_id`.
///
/// Two calls share a key only when their run ids, steps and call ids are
/// equal, up to a SHA-256 collision. A forward key never equals an undo
/// key or a fence key.
///
/// ```
/// use autumn_harvest_agent::reversibility::{EFFECT_KEY_LEN, effect_key, kernel::KeyPurpose};
///
/// let forward = effect_key(KeyPurpose::Forward, "run", 2, "toolu_1");
/// assert!(forward.starts_with("ah1f-"));
/// assert_eq!(forward.len(), EFFECT_KEY_LEN);
/// assert_ne!(forward, effect_key(KeyPurpose::Undo, "run", 2, "toolu_1"));
/// ```
#[must_use]
pub fn effect_key(purpose: KeyPurpose, run_id: &str, step: u32, call_id: &str) -> String {
    let digest = Sha256::digest(key_preimage(
        purpose,
        run_id.as_bytes(),
        step,
        call_id.as_bytes(),
    ));
    let mut key = String::with_capacity(EFFECT_KEY_LEN);
    key.push_str(key_prefix(purpose));
    for byte in digest {
        // Writing to a `String` cannot fail.
        let _ = write!(key, "{byte:02x}");
    }
    key
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::{
        EFFECT_KEY_LEN, FENCE_KEY_PREFIX, FORWARD_KEY_PREFIX, UNDO_KEY_PREFIX, effect_key,
        key_prefix,
    };
    use crate::reversibility::kernel::{KeyPurpose, key_preimage, purpose_byte};

    const PURPOSES: [KeyPurpose; 3] = [KeyPurpose::Forward, KeyPurpose::Undo, KeyPurpose::Fence];

    /// Section 9 of the phase 3 record. Two tuples that join to `r:2:3:c`
    /// give different forward keys. A call id that names an undo does not
    /// give the undo key.
    #[test]
    fn a_naive_join_collides_and_the_key_does_not() {
        let fwd =
            |run: &str, step: u32, call: &str| effect_key(KeyPurpose::Forward, run, step, call);
        assert_ne!(fwd("r", 2, "3:c"), fwd("r:2", 3, "c"));
        assert_ne!(
            fwd("x#undo", 0, "c"),
            effect_key(KeyPurpose::Undo, "x", 0, "c")
        );
        assert_ne!(
            fwd("r", 0, "x#undo"),
            effect_key(KeyPurpose::Undo, "r", 0, "x")
        );
    }

    /// The key is a pure function of its tuple, so a re-run of the call
    /// reads the same key. The pinned value catches any change of the
    /// preimage, which would break the dedupe of a call in flight. The
    /// pinned digest was computed apart from this crate, with the SHA-256
    /// of Python `hashlib` over the same preimage.
    #[test]
    fn the_key_is_stable() {
        let key = effect_key(KeyPurpose::Forward, "run-1", 3, "toolu_1");
        assert_eq!(key, effect_key(KeyPurpose::Forward, "run-1", 3, "toolu_1"));
        assert_eq!(
            key_preimage(KeyPurpose::Forward, b"run-1", 3, b"toolu_1"),
            [
                b"AH\x01\x00".as_slice(),
                &5_u64.to_be_bytes(),
                b"run-1",
                &3_u32.to_be_bytes(),
                &7_u64.to_be_bytes(),
                b"toolu_1",
            ]
            .concat()
        );
        assert_eq!(
            key,
            "ah1f-caa014e999ef507decfd3f61b706135252ecaef8c3a67deef8ea4af67e755a7c"
        );
    }

    #[test]
    fn each_purpose_has_its_prefix_and_byte() {
        assert_eq!(key_prefix(KeyPurpose::Forward), FORWARD_KEY_PREFIX);
        assert_eq!(key_prefix(KeyPurpose::Undo), UNDO_KEY_PREFIX);
        assert_eq!(key_prefix(KeyPurpose::Fence), FENCE_KEY_PREFIX);
        assert_eq!(PURPOSES.map(purpose_byte), [0, 1, 2]);
        for purpose in PURPOSES {
            let key = effect_key(purpose, "", 0, "");
            assert_eq!(key.len(), EFFECT_KEY_LEN);
            assert!(key.starts_with(key_prefix(purpose)), "{key}");
            assert!(key.is_ascii());
        }
    }

    proptest! {
        /// The preimage is injective (V17): two different tuples give two
        /// different preimages.
        #[test]
        fn two_tuples_give_one_preimage_only_when_equal(
            a in (0..3_usize, ".{0,6}", any::<u32>(), ".{0,6}"),
            b in (0..3_usize, ".{0,6}", any::<u32>(), ".{0,6}"),
        ) {
            let preimage = |(p, run, step, call): &(usize, String, u32, String)| {
                key_preimage(PURPOSES[*p], run.as_bytes(), *step, call.as_bytes())
            };
            prop_assert_eq!(preimage(&a) == preimage(&b), a == b);
        }

        /// A tuple and its colon-shifted twin give different keys.
        #[test]
        fn a_colon_shift_changes_the_key(run in "[a-z]{0,4}", step in 0..100_u32, call in "[a-z]{0,4}") {
            let joined = format!("{run}:{step}");
            prop_assert_ne!(
                effect_key(KeyPurpose::Forward, &run, step, &format!("{step}:{call}")),
                effect_key(KeyPurpose::Forward, &joined, step, &call)
            );
        }
    }
}
