//! The TLS key exchange policy that an operator stored.
//!
//! The control file holds one row in `harvest_tls_policy`, as the default
//! shard of Postgres does. A stored policy beats `[harvest.tls]
//! key_exchange` of each process. The plugin reads the row on a timer and
//! applies it, with no restart.
//!
//! A reset stores no policy, so the config decides again. Every set and
//! reset adds one to the revision, so a revision never goes back. The rules
//! of a change are in `autumn_harvest::tls_policy_rules`, so both backends
//! refuse the same change.
//!
//! This crate has no TLS provider. So the functions take and return the
//! policy as its config value, such as `"require-pq"`. The plugin decodes
//! it. The table refuses a value that names no policy.

use autumn_harvest::error::HarvestError;
use autumn_harvest::tls_policy_rules::{
    check_actor, decode_revision, next_revision, revision_column,
};
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension as _, params};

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

/// The text of a rule refusal, as Postgres words it.
fn rule_text(error: HarvestError) -> String {
    match error {
        HarvestError::Config(text) => text,
        other => other.to_string(),
    }
}

/// Read the stored row. `None` when no operator ever stored a policy.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when the read fails, for example on a file with
/// no table. [`SqliteError::Corrupt`] for a row that does not decode.
pub fn read(conn: &Connection) -> SqliteResult<Option<StoredTlsPolicy>> {
    let row: Option<(Option<String>, i64, String, i64)> = conn
        .prepare_cached(
            "SELECT key_exchange, revision, updated_by, updated_at_us \
             FROM harvest_tls_policy WHERE singleton = 1",
        )?
        .query_row([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .optional()?;
    let Some((key_exchange, revision, updated_by, updated_at_us)) = row else {
        return Ok(None);
    };
    let revision = decode_revision(revision).map_err(|e| SqliteError::Corrupt(rule_text(e)))?;
    let updated_at = Timestamp::from_microsecond(updated_at_us).map_err(|error| {
        SqliteError::Corrupt(format!(
            "harvest_tls_policy holds an unreadable time: {error}"
        ))
    })?;
    Ok(Some(StoredTlsPolicy {
        key_exchange,
        revision,
        updated_by,
        updated_at,
    }))
}

/// Store `key_exchange`, or reset with `None`, as `actor`.
///
/// Call it inside a write transaction, such as
/// [`SqliteAuthStore::write_tx`](crate::SqliteAuthStore::write_tx). The
/// transaction holds the write lock of the file from its start. So two
/// changes never read the same revision, as the row lock does on Postgres.
/// The caller inserts the audit row in the same transaction.
///
/// # Errors
///
/// - [`SqliteError::InvalidTlsPolicy`] for a blank actor, a full revision or
///   a call outside a transaction.
/// - [`SqliteError::Corrupt`] for a stored row that does not decode.
/// - [`SqliteError::Sqlite`] when a read or write fails, or the table
///   refuses the value.
pub fn store(
    conn: &Connection,
    key_exchange: Option<&str>,
    actor: &str,
) -> SqliteResult<TlsPolicyChange> {
    check_actor(actor).map_err(|e| SqliteError::InvalidTlsPolicy(rule_text(e)))?;
    if conn.is_autocommit() {
        return Err(SqliteError::InvalidTlsPolicy(
            "a TLS key exchange policy change needs a write transaction".to_owned(),
        ));
    }
    let stored = read(conn)?;
    let old = stored.as_ref().and_then(|row| row.key_exchange.clone());
    let invalid = |e| SqliteError::InvalidTlsPolicy(rule_text(e));
    let revision = next_revision(stored.map(|row| row.revision)).map_err(invalid)?;
    let column = revision_column(revision).map_err(invalid)?;
    conn.prepare_cached(
        "INSERT INTO harvest_tls_policy \
         (singleton, key_exchange, revision, updated_by, updated_at_us) \
         VALUES (1, ?1, ?2, ?3, ?4) \
         ON CONFLICT (singleton) DO UPDATE SET \
         key_exchange = excluded.key_exchange, revision = excluded.revision, \
         updated_by = excluded.updated_by, updated_at_us = excluded.updated_at_us",
    )?
    .execute(params![
        key_exchange,
        column,
        actor,
        Timestamp::now().as_microsecond()
    ])?;
    Ok(TlsPolicyChange {
        old,
        new: key_exchange.map(str::to_owned),
        revision,
    })
}
