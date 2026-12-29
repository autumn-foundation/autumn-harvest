//! The store of stored DAG definitions (issue #3202).
//!
//! Each DAG name has immutable versions and one active pointer.
//!
//! - A version is keyed by the content hash of its canonical document. A
//!   publish of a stored version changes nothing. See [`PublishOutcome`].
//! - A version row never changes. A trigger refuses each `UPDATE`.
//! - An activation is a compare-and-swap on the pointer. See
//!   [`decide_activate`]. Each move adds one row to the activation log, in
//!   the same transaction.
//! - A run never reads the store. Its start input carries the document. See
//!   [`StoredDagRow::start_input`].
//!
//! This module holds the pure kernel and the Postgres queries.
//! `autumn-harvest-sqlite` holds the `SQLite` queries, with the same kernel.
//! `formal/verus/src/stored_dag.rs` proves the kernel.

use jiff::Timestamp;
use serde_json::Value;

use super::document::StoredDagDocument;
use super::workflow::StoredDagStart;
use super::{StoredDagError, document::hash_text};

/// What an activation expects the pointer to be before it moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expected<'a> {
    /// Move the pointer from any state.
    Any,
    /// Move only when the name has no active version.
    Empty,
    /// Move only when this hash is active.
    Hash(&'a str),
}

/// The decision of the kernel for one activation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivateDecision {
    /// The target version is not stored under this name.
    UnknownVersion,
    /// The pointer is not what the caller expects.
    Conflict,
    /// The target is already active. Nothing moves and nothing is logged.
    Unchanged,
    /// Move the pointer and log the move.
    Activate,
}

#[allow(
    clippy::option_if_let_else,
    reason = "the Verus copy of this body cannot call `map_or`"
)]
/// Decide an activation.
///
/// `known` tells if the target is stored under the name. `actual` is the
/// active hash, read under the lock of the name. The checks run in this
/// order: an unknown target, then a failed expectation, then a target that
/// is already active.
///
/// `formal/verus/src/stored_dag.rs` proves this function. The body compares
/// hashes through `match`, so that the Verus copy of it is the same code.
#[must_use]
pub fn decide_activate(
    known: bool,
    actual: Option<&str>,
    expected: Expected<'_>,
    target: &str,
) -> ActivateDecision {
    if !known {
        return ActivateDecision::UnknownVersion;
    }
    let holds = match expected {
        Expected::Any => true,
        Expected::Empty => actual.is_none(),
        Expected::Hash(want) => match actual {
            Some(have) => have == want,
            None => false,
        },
    };
    if !holds {
        return ActivateDecision::Conflict;
    }
    let unchanged = match actual {
        Some(have) => have == target,
        None => false,
    };
    if unchanged {
        return ActivateDecision::Unchanged;
    }
    ActivateDecision::Activate
}

/// The result of a publish.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishOutcome {
    /// The store added the version.
    Stored,
    /// The store already had this version. The first publisher stays on
    /// record.
    AlreadyStored,
}

/// The result of an activation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivateOutcome {
    /// The pointer moved. `from` is the version that was active before.
    Activated {
        /// The previous active hash.
        from: Option<String>,
        /// The count of moves of this name, this one included.
        epoch: u64,
    },
    /// The target was already active.
    Unchanged,
    /// The pointer was not what the caller expected. Nothing moved.
    Conflict {
        /// The active hash.
        actual: Option<String>,
    },
    /// The target is not stored under this name. Nothing moved.
    UnknownVersion,
}

/// One stored version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredDagRow {
    /// The DAG name.
    pub name: String,
    /// The content hash.
    pub hash: String,
    /// The schema version of the document.
    pub schema_version: u32,
    /// The canonical JSON document.
    pub document: String,
    /// Who published the version.
    pub published_by: String,
    /// When the store first got the version.
    pub published_at: Timestamp,
}

impl StoredDagRow {
    /// Parse the document. The method checks that its hash is the stored
    /// hash, so a damaged row never starts a run.
    ///
    /// # Errors
    ///
    /// Returns [`StoredDagError::Parse`] for a damaged document and
    /// [`StoredDagError::HashMismatch`] for a hash that does not match.
    pub fn parse_document(&self) -> Result<StoredDagDocument, StoredDagError> {
        let actual = hash_text(&self.document);
        if actual != self.hash {
            return Err(StoredDagError::HashMismatch {
                expected: self.hash.clone(),
                actual,
            });
        }
        StoredDagDocument::from_json(&self.document)
    }

    /// The start input of a run of this version with `input`. Start
    /// [`STORED_DAG_WORKFLOW`](super::STORED_DAG_WORKFLOW) with it.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`parse_document`](Self::parse_document).
    pub fn start_input(&self, input: Value) -> Result<Value, StoredDagError> {
        StoredDagStart::new(self.parse_document()?, input)?.to_value()
    }
}

/// One move of an active pointer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivationRow {
    /// The position in the log. It only grows.
    pub seq: u64,
    /// The DAG name.
    pub name: String,
    /// The version that was active before. `None` for the first move.
    pub from_hash: Option<String>,
    /// The version that became active.
    pub to_hash: String,
    /// Who moved the pointer.
    pub actor: String,
    /// When the pointer moved.
    pub activated_at: Timestamp,
}

#[cfg(feature = "db")]
pub use pg::{
    activate_dag_definition, active_dag_definition, active_dag_definitions,
    dag_definition_activations, get_dag_definition, list_dag_definitions, publish_dag_definition,
};

/// The Postgres queries.
#[cfg(feature = "db")]
mod pg {
    use diesel::QueryableByName;
    use diesel::sql_types::{BigInt, Bool, Integer, Nullable, Text, Timestamptz};
    use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
    use jiff::Timestamp;

    use super::{
        ActivateDecision, ActivateOutcome, ActivationRow, Expected, PublishOutcome, StoredDagRow,
        decide_activate,
    };
    use crate::error::{HarvestError, HarvestResult, database_error};
    use crate::stored_dag::CheckedDag;

    const ROW_COLUMNS: &str =
        "d.name, d.hash, d.schema_version, d.document, d.published_by, d.published_at";

    #[derive(QueryableByName)]
    struct Row {
        #[diesel(sql_type = Text)]
        name: String,
        #[diesel(sql_type = Text)]
        hash: String,
        #[diesel(sql_type = Integer)]
        schema_version: i32,
        #[diesel(sql_type = Text)]
        document: String,
        #[diesel(sql_type = Text)]
        published_by: String,
        #[diesel(sql_type = Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        published_at: Timestamp,
    }

    impl Row {
        fn decode(self) -> HarvestResult<StoredDagRow> {
            Ok(StoredDagRow {
                name: self.name,
                hash: self.hash,
                schema_version: u32::try_from(self.schema_version).map_err(|_| {
                    HarvestError::Database("a stored DAG schema version is negative".to_string())
                })?,
                document: self.document,
                published_by: self.published_by,
                published_at: self.published_at,
            })
        }
    }

    #[derive(QueryableByName)]
    struct LogRow {
        #[diesel(sql_type = BigInt)]
        seq: i64,
        #[diesel(sql_type = Text)]
        name: String,
        #[diesel(sql_type = Nullable<Text>)]
        from_hash: Option<String>,
        #[diesel(sql_type = Text)]
        to_hash: String,
        #[diesel(sql_type = Text)]
        actor: String,
        #[diesel(sql_type = Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        activated_at: Timestamp,
    }

    #[derive(QueryableByName)]
    struct Head {
        #[diesel(sql_type = Nullable<Text>)]
        active_hash: Option<String>,
        #[diesel(sql_type = Nullable<BigInt>)]
        epoch: Option<i64>,
        #[diesel(sql_type = Bool)]
        known: bool,
    }

    #[derive(QueryableByName)]
    struct Inserted {
        #[diesel(sql_type = Bool)]
        inserted: bool,
    }

    /// Store a checked version. Returns [`PublishOutcome::AlreadyStored`]
    /// when the name already has this hash.
    ///
    /// Only a [`CheckedDag`] can be published, so each stored version passed
    /// the upload check.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Database`] when the statement fails.
    pub async fn publish_dag_definition(
        conn: &mut AsyncPgConnection,
        checked: &CheckedDag,
        published_by: &str,
    ) -> HarvestResult<PublishOutcome> {
        let schema = i32::try_from(checked.document().harvest_dag)
            .map_err(|_| HarvestError::Config("the schema version is out of range".to_string()))?;
        let rows: Vec<Inserted> = diesel::sql_query(
            "INSERT INTO harvest_dag_definitions
                 (name, hash, schema_version, document, published_by)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (name, hash) DO NOTHING
             RETURNING TRUE AS inserted",
        )
        .bind::<Text, _>(&checked.document().name)
        .bind::<Text, _>(checked.hash())
        .bind::<Integer, _>(schema)
        .bind::<Text, _>(checked.canonical_json())
        .bind::<Text, _>(published_by)
        .load(conn)
        .await
        .map_err(database_error)?;
        Ok(if rows.iter().any(|r| r.inserted) {
            PublishOutcome::Stored
        } else {
            PublishOutcome::AlreadyStored
        })
    }

    /// Move the active pointer of `name` to `hash`, when `expected` holds.
    ///
    /// One transaction takes an advisory lock on the name, reads the
    /// pointer, and lets [`decide_activate`] decide. A move upserts the head
    /// row and logs the move with `actor`. So of two activations with the
    /// same expectation, only one moves the pointer.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Database`] when a statement fails.
    pub async fn activate_dag_definition(
        conn: &mut AsyncPgConnection,
        name: &str,
        hash: &str,
        expected: Expected<'_>,
        actor: &str,
    ) -> HarvestResult<ActivateOutcome> {
        Box::pin(conn.transaction(async |conn| {
            diesel::sql_query(
                "SELECT pg_advisory_xact_lock(hashtextextended('harvest_dag_definition:' || $1, 0))",
            )
            .bind::<Text, _>(name)
            .execute(conn)
            .await
            .map_err(database_error)?;
            let heads: Vec<Head> = diesel::sql_query(
                "SELECT h.active_hash, h.epoch,
                        EXISTS (SELECT 1 FROM harvest_dag_definitions d
                                WHERE d.name = $1 AND d.hash = $2) AS known
                 FROM (SELECT 1) AS one
                 LEFT JOIN harvest_dag_definition_heads h ON h.name = $1",
            )
            .bind::<Text, _>(name)
            .bind::<Text, _>(hash)
            .load(conn)
            .await
            .map_err(database_error)?;
            let Some(head) = heads.into_iter().next() else {
                return Err(HarvestError::Database("the head read returned no row".to_string()));
            };
            let actual = head.active_hash;
            match decide_activate(head.known, actual.as_deref(), expected, hash) {
                ActivateDecision::UnknownVersion => Ok(ActivateOutcome::UnknownVersion),
                ActivateDecision::Conflict => Ok(ActivateOutcome::Conflict { actual }),
                ActivateDecision::Unchanged => Ok(ActivateOutcome::Unchanged),
                ActivateDecision::Activate => {
                    let epoch = head.epoch.unwrap_or(0).saturating_add(1);
                    diesel::sql_query(
                        "INSERT INTO harvest_dag_definition_heads (name, active_hash, epoch)
                         VALUES ($1, $2, $3)
                         ON CONFLICT (name) DO UPDATE
                             SET active_hash = EXCLUDED.active_hash,
                                 epoch = EXCLUDED.epoch,
                                 updated_at = NOW()",
                    )
                    .bind::<Text, _>(name)
                    .bind::<Text, _>(hash)
                    .bind::<BigInt, _>(epoch)
                    .execute(conn)
                    .await
                    .map_err(database_error)?;
                    diesel::sql_query(
                        "INSERT INTO harvest_dag_definition_activations
                             (name, from_hash, to_hash, actor)
                         VALUES ($1, $2, $3, $4)",
                    )
                    .bind::<Text, _>(name)
                    .bind::<Nullable<Text>, _>(actual.as_deref())
                    .bind::<Text, _>(hash)
                    .bind::<Text, _>(actor)
                    .execute(conn)
                    .await
                    .map_err(database_error)?;
                    Ok(ActivateOutcome::Activated {
                        from: actual,
                        epoch: u64::try_from(epoch).unwrap_or(u64::MAX),
                    })
                }
            }
        }))
        .await
    }

    /// The active version of `name`, if any.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Database`] when the statement fails.
    pub async fn active_dag_definition(
        conn: &mut AsyncPgConnection,
        name: &str,
    ) -> HarvestResult<Option<StoredDagRow>> {
        let rows: Vec<Row> = diesel::sql_query(format!(
            "SELECT {ROW_COLUMNS}
             FROM harvest_dag_definition_heads h
             JOIN harvest_dag_definitions d ON d.name = h.name AND d.hash = h.active_hash
             WHERE h.name = $1"
        ))
        .bind::<Text, _>(name)
        .load(conn)
        .await
        .map_err(database_error)?;
        rows.into_iter().next().map(Row::decode).transpose()
    }

    /// The active version of each name, ordered by name.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Database`] when the statement fails.
    pub async fn active_dag_definitions(
        conn: &mut AsyncPgConnection,
    ) -> HarvestResult<Vec<StoredDagRow>> {
        let rows: Vec<Row> = diesel::sql_query(format!(
            "SELECT {ROW_COLUMNS}
             FROM harvest_dag_definition_heads h
             JOIN harvest_dag_definitions d ON d.name = h.name AND d.hash = h.active_hash
             ORDER BY h.name"
        ))
        .load(conn)
        .await
        .map_err(database_error)?;
        rows.into_iter().map(Row::decode).collect()
    }

    /// One stored version of `name`, active or not.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Database`] when the statement fails.
    pub async fn get_dag_definition(
        conn: &mut AsyncPgConnection,
        name: &str,
        hash: &str,
    ) -> HarvestResult<Option<StoredDagRow>> {
        let rows: Vec<Row> = diesel::sql_query(format!(
            "SELECT {ROW_COLUMNS}
             FROM harvest_dag_definitions d
             WHERE d.name = $1 AND d.hash = $2"
        ))
        .bind::<Text, _>(name)
        .bind::<Text, _>(hash)
        .load(conn)
        .await
        .map_err(database_error)?;
        rows.into_iter().next().map(Row::decode).transpose()
    }

    /// Every stored version of `name`, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Database`] when the statement fails.
    pub async fn list_dag_definitions(
        conn: &mut AsyncPgConnection,
        name: &str,
    ) -> HarvestResult<Vec<StoredDagRow>> {
        let rows: Vec<Row> = diesel::sql_query(format!(
            "SELECT {ROW_COLUMNS}
             FROM harvest_dag_definitions d
             WHERE d.name = $1
             ORDER BY d.published_at, d.hash"
        ))
        .bind::<Text, _>(name)
        .load(conn)
        .await
        .map_err(database_error)?;
        rows.into_iter().map(Row::decode).collect()
    }

    /// The activation log of `name`, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Database`] when the statement fails.
    pub async fn dag_definition_activations(
        conn: &mut AsyncPgConnection,
        name: &str,
    ) -> HarvestResult<Vec<ActivationRow>> {
        let rows: Vec<LogRow> = diesel::sql_query(
            "SELECT seq, name, from_hash, to_hash, actor, activated_at
             FROM harvest_dag_definition_activations
             WHERE name = $1
             ORDER BY seq",
        )
        .bind::<Text, _>(name)
        .load(conn)
        .await
        .map_err(database_error)?;
        Ok(rows
            .into_iter()
            .map(|r| ActivationRow {
                seq: u64::try_from(r.seq).unwrap_or_default(),
                name: r.name,
                from_hash: r.from_hash,
                to_hash: r.to_hash,
                actor: r.actor,
                activated_at: r.activated_at,
            })
            .collect())
    }
}
