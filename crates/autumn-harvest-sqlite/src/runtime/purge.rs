//! Retention purges.

use std::collections::BTreeMap;

use jiff::Timestamp;

use crate::error::SqliteResult;
use crate::retention;
use crate::retention::{PurgePolicy, PurgeReport};

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Remove each terminal run past the age that `policy` gives its type
    /// (issue #2471).
    ///
    /// The rule is the Postgres one. A type override wins over the global
    /// age. A type with neither stays. A dry run counts the runs and removes
    /// none. The window counts on the real clock, as
    /// [`purge_terminal`](Self::purge_terminal) does.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a read or a delete fails.
    pub fn purge_with(&mut self, policy: &PurgePolicy) -> SqliteResult<PurgeReport> {
        self.purge_with_as_of(Timestamp::now(), policy)
    }

    /// Like [`purge_with`](Self::purge_with), with each window counted back
    /// from `now`. A test seam that ages runs without a sleep.
    ///
    /// # Errors
    ///
    /// See [`purge_with`](Self::purge_with).
    #[doc(hidden)]
    pub fn purge_with_as_of(
        &mut self,
        now: Timestamp,
        policy: &PurgePolicy,
    ) -> SqliteResult<PurgeReport> {
        // A purge removes stored events. The tail check of the cache sees
        // that too. This keeps the cache right with no such check.
        self.history_cache.clear();
        retention::purge_with(&mut self.conn, now.as_microsecond(), policy)
    }

    /// Delete each `DELIVERED` completion delivery whose run is gone, as
    /// each Postgres retention tick does. Returns the rows deleted.
    ///
    /// [`purge_with`](Self::purge_with) runs it on each real call. A pass
    /// with a history archiver calls it once, before its first batch.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a read or a delete fails.
    pub fn reclaim_orphaned_deliveries(&mut self) -> SqliteResult<u64> {
        retention::reclaim_orphaned_deliveries(&mut self.conn)
    }

    /// Read the next batch of archive candidates under `policy`.
    ///
    /// The batch holds the stored history of each run. Pass it to
    /// [`ArchiveBatch::archive`](crate::ArchiveBatch::archive), then to
    /// [`commit_archive_batch`](Self::commit_archive_batch). Returns `None`
    /// when no candidate is left from [`PurgePolicy::resume_from`] on.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a read fails.
    pub fn select_archive_batch(
        &mut self,
        policy: &PurgePolicy,
    ) -> SqliteResult<Option<crate::ArchiveBatch>> {
        self.select_archive_batch_as_of(Timestamp::now(), policy)
    }

    /// Like [`select_archive_batch`](Self::select_archive_batch), with each
    /// window counted back from `now`.
    ///
    /// # Errors
    ///
    /// See [`select_archive_batch`](Self::select_archive_batch).
    #[doc(hidden)]
    pub fn select_archive_batch_as_of(
        &mut self,
        now: Timestamp,
        policy: &PurgePolicy,
    ) -> SqliteResult<Option<crate::ArchiveBatch>> {
        crate::retention_archive::select(&self.conn, now.as_microsecond(), policy)
    }

    /// Remove the archived runs of `batch` that are still candidates.
    ///
    /// The commit checks each run again in one write transaction. A run
    /// that gained a hold, an open recorded fork or a redrive since the read
    /// stays. The report names the blobs to pass to
    /// [`release_blobs`](Self::release_blobs), and the cursor of the next
    /// batch.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a read or a delete fails.
    pub fn commit_archive_batch(
        &mut self,
        batch: crate::ArchiveBatch,
    ) -> SqliteResult<PurgeReport> {
        crate::retention_archive::commit(&mut self.conn, batch)
    }

    /// Remove each terminal run closed more than `older_than` ago (issue
    /// #2031). Returns the number of runs removed.
    ///
    /// The purge removes the run's events, tasks, timers, signals, activity
    /// attempts and row. It works in batches of
    /// [`PURGE_BATCH`](crate::PURGE_BATCH) runs, one short transaction each.
    /// A `RUNNING` run is never removed. A run closed before issue #2027 has
    /// no close time, so it stays. A run under an active legal hold stays
    /// too.
    ///
    /// The rule is the Postgres one: only the close time counts. So the
    /// purge also removes an old run of a chain whose newest run still runs.
    /// Then `successor` of that old run is `ExecutionNotFound`. A keyed
    /// signal that it received no longer dedupes a retry.
    ///
    /// A purged id is gone. A later start with its `workflow_id` creates a
    /// fresh run, as after a Postgres retention sweep. The purge frees pages
    /// for reuse, so the file stops growing. Run `VACUUM` to shrink it.
    ///
    /// The window counts on the real clock, because a terminal write stamps
    /// `closed_at` from the real clock.
    ///
    /// This call keeps the payload blobs of the purged runs. The orphan sweep
    /// deletes them. [`purge_with`](Self::purge_with) names them, for
    /// [`release_blobs`](Self::release_blobs).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a delete fails.
    pub fn purge_terminal(&mut self, older_than: std::time::Duration) -> SqliteResult<u64> {
        self.purge_terminal_as_of(Timestamp::now(), older_than)
    }

    /// Like [`purge_terminal`](Self::purge_terminal), with the window counted
    /// back from `now`. A test seam that ages runs without a sleep.
    ///
    /// # Errors
    ///
    /// See [`purge_terminal`](Self::purge_terminal).
    #[doc(hidden)]
    pub fn purge_terminal_as_of(
        &mut self,
        now: Timestamp,
        older_than: std::time::Duration,
    ) -> SqliteResult<u64> {
        let window = i64::try_from(older_than.as_micros()).unwrap_or(i64::MAX);
        let cutoff = now.as_microsecond().saturating_sub(window);
        self.history_cache.clear();
        retention::purge_terminal(&mut self.conn, now.as_microsecond(), cutoff)
    }

    /// Remove each summary row past the age of `policy`, as the Postgres
    /// summary GC does. Returns the removed rows by workflow type.
    ///
    /// The age counts back from the close of each run. An unbounded policy
    /// keeps every row and runs no query. A dry run counts the rows and
    /// removes none. A real pass records
    /// `harvest.retention.summary_deleted` for each type, as on Postgres.
    ///
    /// A real pass then deletes each completion trigger fire past the same
    /// age, as the Postgres summary GC pass does. A fire stays while its
    /// outbox row or its source run row exists. The count goes to the log
    /// only, as on Postgres. A failed summary GC still runs the fire GC, and
    /// the call returns the first error.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a read or a delete fails.
    pub fn purge_expired_summaries(
        &mut self,
        policy: &autumn_harvest::retention::SummaryPolicy,
        dry_run: bool,
    ) -> SqliteResult<BTreeMap<String, u64>> {
        self.purge_expired_summaries_as_of(Timestamp::now(), policy, dry_run)
    }

    /// Like [`purge_expired_summaries`](Self::purge_expired_summaries), with
    /// at most `batch_size` rows in each write transaction of both GC
    /// passes. It is the Postgres `RetentionConfig::batch_size`. A size of
    /// zero counts as one, as on Postgres.
    ///
    /// # Errors
    ///
    /// See [`purge_expired_summaries`](Self::purge_expired_summaries).
    pub fn purge_expired_summaries_in_batches(
        &mut self,
        policy: &autumn_harvest::retention::SummaryPolicy,
        dry_run: bool,
        batch_size: usize,
    ) -> SqliteResult<BTreeMap<String, u64>> {
        self.purge_expired_summaries_in_batches_as_of(Timestamp::now(), policy, dry_run, batch_size)
    }

    /// Like [`purge_expired_summaries`](Self::purge_expired_summaries), with
    /// the age counted back from `now`. A test seam that ages rows without a
    /// sleep.
    ///
    /// # Errors
    ///
    /// See [`purge_expired_summaries`](Self::purge_expired_summaries).
    #[doc(hidden)]
    pub fn purge_expired_summaries_as_of(
        &mut self,
        now: Timestamp,
        policy: &autumn_harvest::retention::SummaryPolicy,
        dry_run: bool,
    ) -> SqliteResult<BTreeMap<String, u64>> {
        let batch = usize::try_from(crate::summaries::GC_BATCH).unwrap_or(usize::MAX);
        self.purge_expired_summaries_in_batches_as_of(now, policy, dry_run, batch)
    }

    /// Like [`purge_expired_summaries_in_batches`](Self::purge_expired_summaries_in_batches),
    /// with the age counted back from `now`. A test seam that ages rows
    /// without a sleep.
    ///
    /// # Errors
    ///
    /// See [`purge_expired_summaries`](Self::purge_expired_summaries).
    #[doc(hidden)]
    pub fn purge_expired_summaries_in_batches_as_of(
        &mut self,
        now: Timestamp,
        policy: &autumn_harvest::retention::SummaryPolicy,
        dry_run: bool,
        batch_size: usize,
    ) -> SqliteResult<BTreeMap<String, u64>> {
        let Some(age) = policy.retention_age() else {
            return Ok(BTreeMap::new());
        };
        let batch = i64::try_from(batch_size).unwrap_or(i64::MAX).max(1);
        let now = now.as_microsecond();
        let counts = crate::summaries::purge_expired(&mut self.conn, now, age, dry_run, batch);
        if dry_run {
            return counts;
        }
        if let Ok(counts) = &counts {
            for (workflow, count) in counts {
                self.metrics.record_summary_deleted(workflow, *count);
            }
        }
        let fires = crate::summaries::cutoff(now, age).map_or(Ok(0), |cutoff| {
            crate::completion_trigger::purge_expired_fires(&mut self.conn, cutoff, batch)
        });
        let counts = counts?;
        let deleted = fires?;
        if deleted > 0 {
            tracing::debug!(deleted, "harvest-sqlite completion-trigger fire GC");
        }
        Ok(counts)
    }
}
