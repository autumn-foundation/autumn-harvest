//! The write ledger store on Postgres (issue #3072).
//!
//! The store keeps the rows of `harvest_write_ledger` and the sealed keys of
//! `harvest_write_ledger_keys`. [`LedgerRow`] holds the column values, so
//! this module only binds and reads them. The `SQLite` store binds the same
//! values (`autumn_harvest_sqlite::write_ledger`).
//!
//! Each function checks its input before it sends any SQL. A refused batch
//! writes no row.
//!
//! The export stream (issue #3074) adds the claim, the apply, the re-anchor
//! and the verifier of the chain: [`claim_export_batch`] and its siblings.

use diesel::{
    ExpressionMethods as _, Insertable, OptionalExtension as _, QueryDsl as _, Queryable,
    Selectable, SelectableHelper as _,
};
use diesel_async::{AsyncConnection as _, AsyncPgConnection, RunQueryDsl as _};
use jiff_diesel::ToDiesel as _;
use uuid::Uuid;

use super::WriteLedgerError;
use super::code::LedgerCode;
pub use super::export_pg::{
    apply_export_outcome, claim_export_batch, ensure_export_cursor, export_once,
    fire_due_write_ledger_exports, reanchor_export_chain, release_export_claim,
    retire_export_cursor, verify_export_chain,
};
use super::row::{
    LedgerRow, LedgerRowStamp, StoredLedgerEntry, StoredLedgerKey, rows_of_attempt, step_name,
};
use super::stage::{LedgerKeyPlan, StagedWrites, plan_key};
use crate::error::HarvestError;
use crate::ledger_digest::SealedLedgerKey;
use crate::schema::{harvest_write_ledger, harvest_write_ledger_keys};
use crate::time::Timestamp;
use crate::types::ExecutionId;

/// The most rounds of [`destroy_key`] against a concurrent key insert.
///
/// Each round deletes a live key and then adds the marker. A round fails
/// only when another session adds a live key between the two statements.
const DESTROY_ROUNDS: usize = 4;

/// Why a write ledger store call failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WriteLedgerStoreError {
    /// The input, or a stored row, breaks a ledger rule. No SQL wrote a row.
    #[error(transparent)]
    Invalid(#[from] WriteLedgerError),
    /// The database refused a statement.
    #[error("write ledger store: {0}")]
    Database(#[from] diesel::result::Error),
}

impl From<WriteLedgerStoreError> for HarvestError {
    fn from(err: WriteLedgerStoreError) -> Self {
        Self::Database(err.to_string())
    }
}

#[derive(Insertable)]
#[diesel(table_name = harvest_write_ledger)]
struct NewRow<'a> {
    workflow_exec_id: Uuid,
    activity_id: Uuid,
    attempt: i64,
    entry_index: i32,
    step: &'a str,
    activity_type: &'a str,
    occurred_at: jiff_diesel::Timestamp,
    call_exec_id: Option<Uuid>,
    call_step: Option<i64>,
    call_id: Option<&'a str>,
    tool: Option<&'a str>,
    outcome: Option<&'a str>,
    unknown_cause: Option<&'a str>,
    unknown_attempt: Option<i64>,
    class_scope: Option<&'a str>,
    class_code: Option<&'a str>,
    class_declared: Option<&'a str>,
    class_basis: Option<&'a str>,
    flags: i16,
    residue: &'a str,
    irreversible: &'a str,
    violations: &'a str,
    waiver: Option<&'a str>,
    compensation: Option<&'a str>,
    input_digest: Option<&'a [u8]>,
    output_digest: Option<&'a [u8]>,
}

impl<'a> NewRow<'a> {
    fn of(row: &'a LedgerRow) -> Result<Self, WriteLedgerError> {
        let occurred_at = Timestamp::from_microsecond(row.occurred_at_us)
            .map_err(|_| WriteLedgerError::Row("occurred_at"))?;
        Ok(Self {
            workflow_exec_id: row.execution_id,
            activity_id: row.activity_id,
            attempt: row.attempt,
            entry_index: row.entry_index,
            step: row.step,
            activity_type: &row.activity_type,
            occurred_at: occurred_at.to_diesel(),
            call_exec_id: row.call_execution_id,
            call_step: row.call_step,
            call_id: row.call_id.as_deref(),
            tool: row.tool.as_deref(),
            outcome: row.outcome.as_deref(),
            unknown_cause: row.unknown_cause.as_deref(),
            unknown_attempt: row.unknown_attempt,
            class_scope: row.class_scope.as_deref(),
            class_code: row.class_code.as_deref(),
            class_declared: row.class_declared.as_deref(),
            class_basis: row.class_basis.as_deref(),
            flags: row.flags,
            residue: &row.residue,
            irreversible: &row.irreversible,
            violations: &row.violations,
            waiver: row.waiver.as_deref(),
            compensation: row.compensation.as_deref(),
            input_digest: row.input_digest.as_deref(),
            output_digest: row.output_digest.as_deref(),
        })
    }
}

#[derive(Queryable, Selectable)]
#[diesel(table_name = harvest_write_ledger)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub(super) struct ReadRow {
    workflow_exec_id: Uuid,
    activity_id: Uuid,
    attempt: i64,
    entry_index: i32,
    step: String,
    activity_type: String,
    occurred_at: jiff_diesel::Timestamp,
    call_exec_id: Option<Uuid>,
    call_step: Option<i64>,
    call_id: Option<String>,
    tool: Option<String>,
    outcome: Option<String>,
    unknown_cause: Option<String>,
    unknown_attempt: Option<i64>,
    class_scope: Option<String>,
    class_code: Option<String>,
    class_declared: Option<String>,
    class_basis: Option<String>,
    flags: i16,
    residue: String,
    irreversible: String,
    violations: String,
    waiver: Option<String>,
    compensation: Option<String>,
    input_digest: Option<Vec<u8>>,
    output_digest: Option<Vec<u8>>,
    pub(super) export_seq: Option<i64>,
    pub(super) chain_prev: Option<Vec<u8>>,
    pub(super) chain_hash: Option<Vec<u8>>,
}

impl ReadRow {
    pub(super) fn into_stored(self) -> Result<StoredLedgerEntry, WriteLedgerError> {
        let stamp = LedgerRowStamp {
            export_seq: self.export_seq,
            chain_prev: self.chain_prev,
            chain_hash: self.chain_hash,
        };
        let row = LedgerRow {
            execution_id: self.workflow_exec_id,
            activity_id: self.activity_id,
            attempt: self.attempt,
            entry_index: self.entry_index,
            step: step_name(&self.step)?,
            activity_type: self.activity_type,
            occurred_at_us: self.occurred_at.to_jiff().as_microsecond(),
            call_execution_id: self.call_exec_id,
            call_step: self.call_step,
            call_id: self.call_id,
            tool: self.tool,
            outcome: self.outcome,
            unknown_cause: self.unknown_cause,
            unknown_attempt: self.unknown_attempt,
            class_scope: self.class_scope,
            class_code: self.class_code,
            class_declared: self.class_declared,
            class_basis: self.class_basis,
            flags: self.flags,
            residue: self.residue,
            irreversible: self.irreversible,
            violations: self.violations,
            waiver: self.waiver,
            compensation: self.compensation,
            input_digest: self.input_digest,
            output_digest: self.output_digest,
        };
        row.into_stored(stamp)
    }
}

/// Store the entries of one activity attempt, in order.
///
/// Call it in the transaction that resolves the attempt, so the rows commit
/// with it or not at all. The position of an entry in `entries` is its
/// `entry_index`. A repeated insert of one attempt adds no row. An empty
/// slice sends no SQL.
///
/// Returns the count of rows that the call added.
///
/// # Errors
///
/// - [`WriteLedgerStoreError::Invalid`] when the entries break a rule of
///   [`rows_of_attempt`]. No row is written.
/// - [`WriteLedgerStoreError::Database`] when the insert fails.
pub async fn insert_entries(
    conn: &mut AsyncPgConnection,
    entries: &[super::WriteLedgerEntry],
) -> Result<usize, WriteLedgerStoreError> {
    let rows = rows_of_attempt(entries)?;
    if rows.is_empty() {
        return Ok(0);
    }
    let mut values = Vec::with_capacity(rows.len());
    for row in &rows {
        values.push(NewRow::of(row)?);
    }
    let added = diesel::insert_into(harvest_write_ledger::table)
        .values(&values)
        .on_conflict_do_nothing()
        .execute(conn)
        .await?;
    Ok(added)
}

/// The stored entries of `execution`, in time order, then by attempt and
/// position.
///
/// A compensation entry is stored under the run that compensates, so it is
/// in the entries of that run.
///
/// # Errors
///
/// - [`WriteLedgerStoreError::Database`] when the query fails.
/// - [`WriteLedgerStoreError::Invalid`] when a stored row breaks a rule.
pub async fn entries_of(
    conn: &mut AsyncPgConnection,
    execution: ExecutionId,
) -> Result<Vec<StoredLedgerEntry>, WriteLedgerStoreError> {
    use harvest_write_ledger::dsl as l;
    let rows: Vec<ReadRow> = l::harvest_write_ledger
        .filter(l::workflow_exec_id.eq(execution.as_uuid()))
        .order((l::occurred_at, l::activity_id, l::attempt, l::entry_index))
        .select(ReadRow::as_select())
        .load(conn)
        .await?;
    let mut stored = Vec::with_capacity(rows.len());
    for row in rows {
        stored.push(row.into_stored()?);
    }
    Ok(stored)
}

/// Store the sealed digest key of `execution`, sealed under the root
/// `root_id`.
///
/// A run keeps its first key. Returns `false` when the run already has a
/// key or a marker of a destroyed key, so a destroyed key never comes back.
///
/// # Errors
///
/// [`WriteLedgerStoreError::Database`] when the insert fails.
pub async fn insert_key(
    conn: &mut AsyncPgConnection,
    execution: ExecutionId,
    root_id: &LedgerCode,
    sealed: &SealedLedgerKey,
) -> Result<bool, WriteLedgerStoreError> {
    use harvest_write_ledger_keys::dsl as k;
    let added = diesel::insert_into(k::harvest_write_ledger_keys)
        .values((
            k::workflow_exec_id.eq(execution.as_uuid()),
            k::root_id.eq(Some(root_id.as_str())),
            k::sealed_key.eq(Some(sealed.as_bytes().as_slice())),
        ))
        .on_conflict_do_nothing()
        .execute(conn)
        .await?;
    Ok(added == 1)
}

/// The key row of `execution`, or `None` when the run has none.
///
/// # Errors
///
/// - [`WriteLedgerStoreError::Database`] when the query fails.
/// - [`WriteLedgerStoreError::Invalid`] when the stored row breaks a rule.
pub async fn load_key(
    conn: &mut AsyncPgConnection,
    execution: ExecutionId,
) -> Result<Option<StoredLedgerKey>, WriteLedgerStoreError> {
    use harvest_write_ledger_keys::dsl as k;
    let row: Option<(Option<String>, Option<Vec<u8>>)> = k::harvest_write_ledger_keys
        .filter(k::workflow_exec_id.eq(execution.as_uuid()))
        .select((k::root_id, k::sealed_key))
        .first(conn)
        .await
        .optional()?;
    match row {
        None => Ok(None),
        Some((root_id, sealed)) => Ok(Some(StoredLedgerKey::from_columns(root_id, sealed)?)),
    }
}

/// Destroy the digest key of `execution`, and leave a marker row.
///
/// The marker holds no key material. It keeps [`insert_key`] from adding a
/// fresh key for the run. No ledger row changes, so the chain still
/// verifies. The live store and the root cannot recompute an old digest. The
/// deleted row stays as a dead tuple until `VACUUM`, and in the WAL archive
/// and each base backup, until those copies expire. A run with no key gets
/// the marker too.
///
/// Returns `true` when a live key was deleted. Erasure (issue #3075) calls
/// it. It runs in one transaction, or a savepoint inside the caller's.
///
/// # Errors
///
/// - [`WriteLedgerStoreError::Database`] when a statement fails.
/// - [`WriteLedgerStoreError::Invalid`] with the rule `key_destroy` when
///   another session adds a key in each of [`DESTROY_ROUNDS`] rounds.
pub async fn destroy_key(
    conn: &mut AsyncPgConnection,
    execution: ExecutionId,
) -> Result<bool, WriteLedgerStoreError> {
    let id = execution.as_uuid();
    Box::pin(
        conn.transaction::<bool, WriteLedgerStoreError, _>(async move |conn| {
            use harvest_write_ledger_keys::dsl as k;
            let mut deleted = false;
            for _ in 0..DESTROY_ROUNDS {
                let gone = diesel::delete(
                    k::harvest_write_ledger_keys
                        .filter(k::workflow_exec_id.eq(id))
                        .filter(k::root_id.is_not_null()),
                )
                .execute(conn)
                .await?;
                deleted |= gone > 0;
                let marked = diesel::insert_into(k::harvest_write_ledger_keys)
                    .values((
                        k::workflow_exec_id.eq(id),
                        k::root_id.eq(None::<&str>),
                        k::sealed_key.eq(None::<&[u8]>),
                    ))
                    .on_conflict_do_nothing()
                    .execute(conn)
                    .await?;
                if marked == 1
                    || load_key(conn, execution).await? == Some(StoredLedgerKey::Destroyed)
                {
                    return Ok(deleted);
                }
            }
            Err(WriteLedgerError::Row("key_destroy").into())
        }),
    )
    .await
}

/// Delete every key row of `execution`, a live key or a marker (issue
/// #3075).
///
/// Retention calls it in the transaction that deletes or demotes the run.
/// Erasure calls it for a run that only a summary keeps. The run is gone,
/// so no later attempt can add a key, and the row needs no marker. No
/// ledger row changes.
///
/// Returns `true` when a live key was deleted.
///
/// # Errors
///
/// [`WriteLedgerStoreError::Database`] when the delete fails.
pub async fn delete_keys_of_run(
    conn: &mut AsyncPgConnection,
    execution: ExecutionId,
) -> Result<bool, WriteLedgerStoreError> {
    use harvest_write_ledger_keys::dsl as k;
    let roots: Vec<Option<String>> = diesel::delete(
        k::harvest_write_ledger_keys.filter(k::workflow_exec_id.eq(execution.as_uuid())),
    )
    .returning(k::root_id)
    .get_results(conn)
    .await?;
    let mut live = false;
    for root in &roots {
        live |= root.is_some();
    }
    Ok(live)
}

/// Store the staged entries of one attempt, with their digests (issue
/// #3073).
///
/// Call it in the transaction that completes the attempt, beside the LLM
/// cost ledger rows. When an entry holds a value to digest, the call loads
/// the key of the run, or creates a random one and stores it sealed. A
/// destroyed key, or a key under a retired root, leaves each digest unset.
///
/// Returns the count of rows that the call added.
///
/// # Errors
///
/// The errors of [`load_key`], [`insert_key`] and [`insert_entries`].
pub async fn insert_staged(
    conn: &mut AsyncPgConnection,
    staged: StagedWrites,
) -> Result<usize, WriteLedgerStoreError> {
    let execution = staged.execution();
    let key = if staged.needs_key() {
        key_of(conn, &staged, execution).await?
    } else {
        None
    };
    let entries = staged.into_entries(key.as_ref());
    insert_entries(conn, &entries).await
}

/// The live key of `execution`, created when the run has none.
async fn key_of(
    conn: &mut AsyncPgConnection,
    staged: &StagedWrites,
    execution: ExecutionId,
) -> Result<Option<crate::ledger_digest::LedgerKey>, WriteLedgerStoreError> {
    let stored = load_key(conn, execution).await?;
    match plan_key(staged.config(), execution, stored) {
        LedgerKeyPlan::Use(key) => Ok(Some(key)),
        LedgerKeyPlan::NoDigest(_) => Ok(None),
        LedgerKeyPlan::Create {
            key,
            root_id,
            sealed,
        } => {
            if insert_key(conn, execution, &root_id, &sealed).await? {
                return Ok(Some(key));
            }
            // Another attempt of the run stored its key first. Use that key.
            let stored = load_key(conn, execution).await?;
            match plan_key(staged.config(), execution, stored) {
                LedgerKeyPlan::Use(key) => Ok(Some(key)),
                LedgerKeyPlan::NoDigest(_) | LedgerKeyPlan::Create { .. } => Ok(None),
            }
        }
    }
}
