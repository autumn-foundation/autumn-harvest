//! The TLS key exchange policy that an operator stored.

use jiff::Timestamp;
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

/// The stored row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredTlsPolicy {
    /// The stored policy. `None` after a reset: the config decides.
    pub key_exchange: Option<String>,
    /// The number of sets and resets so far.
    pub revision: u64,
    /// The actor of the last change.
    pub updated_by: String,
    /// The time of the last change.
    pub updated_at: Timestamp,
}

/// One set or reset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsPolicyChange {
    /// The stored policy before the change.
    pub old: Option<String>,
    /// The stored policy after the change. `None` after a reset.
    pub new: Option<String>,
    /// The revision after the change.
    pub revision: u64,
}

/// Read the stored row.
///
/// # Errors
///
/// Not ported yet.
pub fn read(_conn: &Connection) -> SqliteResult<Option<StoredTlsPolicy>> {
    Err(SqliteError::Unsupported("the TLS policy store".to_owned()))
}

/// Store `key_exchange`, or reset with `None`, as `actor`.
///
/// # Errors
///
/// Not ported yet.
pub fn store(
    _conn: &Connection,
    _key_exchange: Option<&str>,
    _actor: &str,
) -> SqliteResult<TlsPolicyChange> {
    Err(SqliteError::Unsupported("the TLS policy store".to_owned()))
}
