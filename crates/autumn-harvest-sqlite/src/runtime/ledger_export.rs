//! The write ledger export of a runtime (issue #3074).
//!
//! It is the twin of the Postgres resident that streams the ledger beside
//! the audit export. Each file is shard 0. An embedded app calls
//! [`SqliteRuntime::export_write_ledger_once`] on its own cadence. The
//! `SQLite` plugin splits the same steps: it claims and applies on the
//! driver task, and it delivers on a task of its own.
//!
//! With no export in the config, each method returns before any query.

use autumn_harvest::audit_chain::{ChainCheckpoint, ChainReport, KnownLink};
use autumn_harvest::audit_export::ExportOutcome;
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest::time::Timestamp;
use autumn_harvest::write_ledger::{
    LedgerClaim, LedgerCode, WriteLedgerExport, apply_reserve, deliver_ledger_claim,
};

use super::SqliteRuntime;
use crate::error::SqliteResult;
use crate::write_ledger_export::{
    apply_export_outcome, claim_export_batch, ensure_export_cursor, reanchor_export_chain,
    release_export_claim, verify_export_chain,
};

/// The shard of each file.
const SHARD: i32 = 0;

/// The time that the apply keeps at the end of a lease. One writer turn on
/// a local file needs far less.
const APPLY_RESERVE: std::time::Duration = std::time::Duration::from_secs(1);

impl SqliteRuntime {
    /// Set the stream id of the ledger export of this file.
    ///
    /// A receiver dedupes on the stream, the shard and the seq. Each file
    /// is shard 0 with its own seq from 1. So two files that stream to one
    /// receiver each need their own stream id. The `SQLite` plugin gives each
    /// fleet tenant file one. Set it before the first claim: the cursor row
    /// and each link carry it.
    pub fn set_write_ledger_stream(&mut self, stream: LedgerCode) {
        self.write_ledger_stream = stream;
    }

    /// The stream id of the ledger export of this file.
    #[must_use]
    pub const fn write_ledger_stream(&self) -> &LedgerCode {
        &self.write_ledger_stream
    }

    /// The export of the write ledger switch, if any.
    #[must_use]
    pub fn write_ledger_export(&self) -> Option<WriteLedgerExport> {
        self.write_ledger
            .as_deref()
            .and_then(autumn_harvest::write_ledger::WriteLedgerConfig::export)
            .cloned()
    }

    /// Claim the next batch of the ledger stream: the first writer turn.
    ///
    /// It provisions the cursor, stamps a seq and a link on the unstamped
    /// rows, and takes the next epoch. Returns `None` with no export, or
    /// when nothing is due.
    ///
    /// # Errors
    ///
    /// The errors of `write_ledger::claim_export_batch`.
    pub fn claim_write_ledger_export(&self) -> SqliteResult<Option<LedgerClaim>> {
        let Some(export) = self.write_ledger_export() else {
            return Ok(None);
        };
        let now = Timestamp::now();
        let stream = &self.write_ledger_stream;
        ensure_export_cursor(&self.conn, stream, SHARD, now)?;
        claim_export_batch(&self.conn, &export, stream, SHARD, now)
    }

    /// Apply the outcome of a delivery of `claim`: the second writer turn.
    ///
    /// It is guarded on the epoch of the claim. Returns the count of
    /// records that the sink acknowledged and the cursor moved past.
    ///
    /// # Errors
    ///
    /// The errors of `write_ledger::apply_export_outcome`.
    pub fn apply_write_ledger_export(
        &self,
        claim: &LedgerClaim,
        outcome: &ExportOutcome,
    ) -> SqliteResult<usize> {
        let applied = apply_export_outcome(
            &self.conn,
            &claim.stream_id,
            claim.shard,
            claim.claim_epoch,
            outcome,
            Timestamp::now(),
        )?;
        Ok(match outcome {
            ExportOutcome::Advance { .. } if applied => claim.records.len(),
            ExportOutcome::Advance { .. } => {
                tracing::warn!(
                    claim_epoch = claim.claim_epoch,
                    "a write ledger batch was acknowledged after its claim was superseded; \
                     the cursor did not move and the batch goes again"
                );
                0
            }
            ExportOutcome::Backoff {
                last_status,
                last_error,
                consecutive_failures,
                ..
            } => {
                tracing::warn!(
                    status = ?last_status,
                    error = ?last_error,
                    consecutive_failures,
                    "write ledger delivery failed; the cursor holds"
                );
                0
            }
        })
    }

    /// Give up `claim` before its delivery ends, as a shutdown does.
    ///
    /// It ends the lease and keeps the epoch, so the next claim sends the
    /// same rows at once. A superseded claim changes nothing.
    ///
    /// # Errors
    ///
    /// The errors of `write_ledger::release_export_claim`.
    pub fn release_write_ledger_export(&self, claim: &LedgerClaim) -> SqliteResult<()> {
        release_export_claim(
            &self.conn,
            &claim.stream_id,
            claim.shard,
            claim.claim_epoch,
            Timestamp::now(),
        )
    }

    /// Export one batch of the ledger stream: claim, deliver, apply.
    ///
    /// The delivery ends before the lease does, so the apply runs inside it.
    /// Returns the count of records that the sink acknowledged. Returns 0
    /// before any query when the switch has no export.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::claim_write_ledger_export`] and
    /// [`Self::apply_write_ledger_export`]. A sink failure is no error: it
    /// becomes a backoff of the cursor.
    pub async fn export_write_ledger_once(&mut self) -> SqliteResult<usize> {
        let Some(export) = self.write_ledger_export() else {
            return Ok(0);
        };
        let Some(claim) = self.claim_write_ledger_export()? else {
            return Ok(0);
        };
        let outcome = deliver_write_ledger_claim(&export, &claim).await;
        self.apply_write_ledger_export(&claim, &outcome)
    }

    /// Verify the chain of the ledger stream under any of `keys`.
    ///
    /// Pass `known_head`, the newest link that a check outside the file
    /// saw, to detect a restored older file.
    ///
    /// # Errors
    ///
    /// The errors of `write_ledger::verify_export_chain`.
    pub fn verify_write_ledger_chain(
        &self,
        keys: &[CallbackSecret],
        known_head: Option<KnownLink>,
    ) -> SqliteResult<ChainReport> {
        verify_export_chain(
            &self.conn,
            &self.write_ledger_stream,
            SHARD,
            keys,
            known_head,
        )
    }

    /// Start a new chain after the stamped rows, signed with the chain key
    /// of the export. Returns `None` with no export or no cursor.
    ///
    /// # Errors
    ///
    /// The errors of `write_ledger::reanchor_export_chain`.
    pub fn reanchor_write_ledger_chain(&self) -> SqliteResult<Option<ChainCheckpoint>> {
        let Some(export) = self.write_ledger_export() else {
            return Ok(None);
        };
        reanchor_export_chain(
            &self.conn,
            &self.write_ledger_stream,
            SHARD,
            export.chain_key(),
        )
    }
}

/// Deliver `claim` through `export` once, as the core streamer does.
///
/// The plugin runs it on a task apart from the driver, so the writer stays
/// free while the sink answers.
pub async fn deliver_write_ledger_claim(
    export: &WriteLedgerExport,
    claim: &LedgerClaim,
) -> ExportOutcome {
    let reserve = apply_reserve(export.lease(), APPLY_RESERVE);
    deliver_ledger_claim(export, claim, reserve).await
}
