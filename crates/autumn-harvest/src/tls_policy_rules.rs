//! The rules of a stored TLS key exchange policy, apart from its backend.
//!
//! An operator stores a policy in `harvest_tls_policy`. Postgres keeps the
//! row on the default shard, and SQLite keeps it in the control file. Both
//! stores call these rules. So the two backends refuse the same change, and
//! they count the same revision.
//!
//! Every set and every reset adds one to the revision, so a revision never
//! goes back. The column is a signed 64-bit integer on both backends.
//!
//! This module needs no TLS provider, because the SQLite crate builds
//! without one. The typed row is in `pq_tls::stored`.

use crate::error::{HarvestError, HarvestResult};

/// The refusal of a change with a blank actor.
pub const ACTOR_REQUIRED: &str = "a TLS key exchange policy change needs an actor";

/// Refuse a change whose actor is blank.
///
/// # Errors
///
/// [`HarvestError::Config`] with [`ACTOR_REQUIRED`].
pub fn check_actor(actor: &str) -> HarvestResult<()> {
    if actor.trim().is_empty() {
        return Err(HarvestError::Config(ACTOR_REQUIRED.to_owned()));
    }
    Ok(())
}

/// Decode a stored revision. A negative value is an error, never a zero.
///
/// # Errors
///
/// [`HarvestError::Config`] for a negative value.
pub fn decode_revision(raw: i64) -> HarvestResult<u64> {
    u64::try_from(raw).map_err(|_| {
        HarvestError::Config(format!(
            "harvest_tls_policy holds an unreadable revision ({raw})"
        ))
    })
}

/// The revision after one change of a row at `stored`. A first change has
/// no row, so its revision is 1.
///
/// # Errors
///
/// [`HarvestError::Config`] when the column cannot hold the next revision.
pub fn next_revision(stored: Option<u64>) -> HarvestResult<u64> {
    let next = stored.unwrap_or(0).saturating_add(1);
    revision_column(next)?;
    Ok(next)
}

/// The column value of `revision`.
///
/// # Errors
///
/// [`HarvestError::Config`] when the column cannot hold `revision`.
pub fn revision_column(revision: u64) -> HarvestResult<i64> {
    i64::try_from(revision).map_err(|_| {
        HarvestError::Config("the TLS key exchange policy revision is full".to_owned())
    })
}

#[cfg(test)]
mod tests {
    use super::{ACTOR_REQUIRED, check_actor, decode_revision, next_revision, revision_column};
    use crate::error::HarvestError;

    #[test]
    fn a_blank_actor_is_refused() {
        for actor in ["", " ", "\t"] {
            let error = check_actor(actor).expect_err("refused");
            assert!(
                matches!(&error, HarvestError::Config(text) if text == ACTOR_REQUIRED),
                "{error}"
            );
        }
        check_actor("ops").expect("an actor passes");
    }

    #[test]
    fn each_change_adds_one_to_the_revision() {
        assert_eq!(next_revision(None).expect("first"), 1);
        assert_eq!(next_revision(Some(1)).expect("second"), 2);
        let full = u64::try_from(i64::MAX).expect("fits");
        assert!(next_revision(Some(full)).is_err(), "the column is full");
        assert!(next_revision(Some(u64::MAX)).is_err(), "no wrap");
        assert_eq!(revision_column(7).expect("fits"), 7);
    }

    #[test]
    fn a_negative_revision_does_not_decode() {
        assert_eq!(decode_revision(3).expect("decodes"), 3);
        assert!(decode_revision(-1).is_err());
    }
}
