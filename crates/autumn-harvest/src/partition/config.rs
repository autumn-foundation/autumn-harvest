//! Options, reports and outcomes of the partition operations.

use super::constants::DEFAULT_COHORT_WIDTH_SECS;
use super::constants::DEFAULT_LOOKAHEAD_COHORTS;
use super::constants::MAX_COHORT_WIDTH_SECS;
use super::constants::MIN_COHORT_WIDTH_SECS;
use jiff::Timestamp;
use std::time::Duration;

/// The physical layout of `harvest_events` on a given shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case", tag = "layout")]
#[non_exhaustive]
pub enum EventLayout {
    /// The stock ordinary table. Every pre-#958 deployment, until an operator
    /// opts in.
    Unpartitioned,
    /// Native range partitioning on `cohort`, with the width the operator chose
    /// when enabling.
    Partitioned {
        /// Cohort width in seconds, read back from the deployed
        /// `harvest_event_cohort` function.
        cohort_width_secs: i64,
    },
}

impl EventLayout {
    /// Whether this layout reclaims by partition drop.
    #[must_use]
    pub const fn is_partitioned(&self) -> bool {
        matches!(self, Self::Partitioned { .. })
    }

    /// The cohort width, or the default for an unpartitioned deployment.
    #[must_use]
    pub const fn cohort_width_secs(&self) -> i64 {
        match self {
            Self::Unpartitioned => DEFAULT_COHORT_WIDTH_SECS,
            Self::Partitioned { cohort_width_secs } => *cohort_width_secs,
        }
    }
}

/// Options for converting a shard to the partitioned layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnableOptions {
    /// Cohort width in seconds. Governs both reclamation granularity and the
    /// live partition count (`retention horizon / width + lookahead`).
    pub cohort_width_secs: i64,
    /// How many cohorts ahead of "now" to pre-create.
    pub lookahead_cohorts: u32,
    /// How long to wait for the `ACCESS EXCLUSIVE` lock on `harvest_events`
    /// during the swap before giving up. Failing fast is correct: a conversion
    /// that queues behind a long transaction would block every append behind
    /// it.
    pub lock_timeout: Duration,
    /// Convert even when a logical-replication publication covers
    /// `harvest_events`.
    ///
    /// See [`incompatible_publications`](super::incompatible_publications) for the two ways that breaks a standby
    /// and why `publish_via_partition_root` alone is not enough. Set this only
    /// when the subscriber runs the partitioned layout too, or when the
    /// publication is not feeding a Harvest standby at all.
    ///
    /// Does not cover a publication that EXPLICITLY lists `harvest_events`
    /// (`FOR TABLE harvest_events`, or `ADD TABLE harvest_events`), as
    /// opposed to one covering it via `FOR ALL TABLES` or
    /// `FOR TABLES IN SCHEMA`. See [`explicitly_published_by`](super::explicitly_published_by). An
    /// explicit membership is pinned to the relation's OID. It does not
    /// follow the rename-and-recreate this conversion performs, so the
    /// conversion still refuses on that case regardless of this flag.
    pub allow_incompatible_publications: bool,
}

impl Default for EnableOptions {
    fn default() -> Self {
        Self {
            cohort_width_secs: DEFAULT_COHORT_WIDTH_SECS,
            lookahead_cohorts: DEFAULT_LOOKAHEAD_COHORTS,
            lock_timeout: Duration::from_secs(5),
            allow_incompatible_publications: false,
        }
    }
}

impl EnableOptions {
    /// Reject configurations that cannot produce a working layout.
    ///
    /// # Errors
    ///
    /// [`HarvestError::Config`](crate::error::HarvestError::Config) when the cohort width is outside
    /// [`MIN_COHORT_WIDTH_SECS`]..=[`MAX_COHORT_WIDTH_SECS`], or when the
    /// lookahead is zero (which would leave every append landing in the
    /// `DEFAULT` partition).
    pub fn validate(&self) -> crate::error::HarvestResult<()> {
        use crate::error::HarvestError;
        if self.cohort_width_secs < MIN_COHORT_WIDTH_SECS
            || self.cohort_width_secs > MAX_COHORT_WIDTH_SECS
        {
            return Err(HarvestError::Config(format!(
                "cohort width {}s is outside the supported range \
                 {MIN_COHORT_WIDTH_SECS}s..={MAX_COHORT_WIDTH_SECS}s",
                self.cohort_width_secs
            )));
        }
        if self.lookahead_cohorts == 0 {
            return Err(HarvestError::Config(
                "lookahead_cohorts must be at least 1; with no lookahead every \
                 append lands in the DEFAULT partition and reclamation stalls"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

/// Which conversion path [`enable_partitioning`](super::enable_partitioning) took.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case", tag = "mode")]
#[non_exhaustive]
pub enum EnableMode {
    /// `harvest_events` was already partitioned; nothing changed.
    AlreadyPartitioned,
    /// The table was empty, so it was recreated as partitioned outright.
    /// Instant, no data movement.
    Fresh,
    /// The table had rows, so it was attached whole as the pre-cutover
    /// partition. No row is copied or rewritten.
    AttachLegacy {
        /// Exclusive upper bound of the legacy partition. Every execution that
        /// existed at conversion time has a cohort strictly below this. So all
        /// of its events stay in the legacy partition together, including
        /// ones appended *after* the conversion.
        cutover: Timestamp,
    },
}

/// What [`enable_partitioning`](super::enable_partitioning) did.
#[derive(Debug, Clone, serde::Serialize)]
pub struct EnableReport {
    /// The conversion path taken.
    pub mode: EnableMode,
    /// Cohort partitions created for the lookahead window.
    pub partitions_created: Vec<String>,
    /// The active cohort width after conversion.
    pub cohort_width_secs: i64,
}

/// One partition of `harvest_events`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct PartitionInfo {
    /// Table name.
    pub name: String,
    /// Inclusive lower bound; `None` for `MINVALUE` (the legacy partition) and
    /// for the `DEFAULT` partition.
    pub lower: Option<Timestamp>,
    /// Exclusive upper bound; `None` for `MAXVALUE` and for `DEFAULT`.
    pub upper: Option<Timestamp>,
    /// Whether this is the catch-all `DEFAULT` partition.
    pub is_default: bool,
}

/// Tuning for one sweep pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweepOptions {
    /// Maximum partitions to drop in one pass.
    ///
    /// Each drop takes a brief `ACCESS EXCLUSIVE` lock on the parent. An
    /// unbounded pass could hold off the append path until a whole backlog
    /// drops. Bounded passes converge over successive ticks instead.
    pub max_drops: usize,
    /// Maximum partitions to *evaluate* in one pass, dropped or not.
    ///
    /// `max_drops` bounds successful drops, not the work of finding them. A
    /// blocked partition still costs a full gate evaluation — up to a tier-3
    /// scan under `exact_scan_timeout`. It does not count against
    /// `max_drops`. A shard with one long-lived execution pinning many old
    /// cohorts can then spend an entire tick evaluating every closed
    /// partition. It drops none, at up to `partitions × exact_scan_timeout`.
    /// This field bounds that cost directly. [`SweepOutcome::truncated`]
    /// reports when the budget was reached before every partition was
    /// considered.
    pub max_attempts: usize,
    /// How long to wait for that lock before giving up on a partition.
    ///
    /// Failing fast and retrying next tick keeps the concurrent-p99 budget. A
    /// sweep must never queue behind a long-running transaction while every
    /// append queues behind the sweep.
    pub lock_timeout: Duration,
    /// Opt-in targeted `DELETE` of orphan rows in a cohort that a straggler
    /// execution has pinned for longer than this.
    ///
    /// `None` (the default) means the sweeper issues **zero** row-level deletes
    /// against `harvest_events` — the strongest reading of AC3. Set it when a
    /// deployment has long-lived executions whose cohorts would otherwise pin
    /// their siblings' rows indefinitely.
    pub straggler_grace: Option<Duration>,
    /// Rows per straggler `DELETE` statement, so a straggler pass cannot open
    /// an unbounded transaction.
    pub straggler_batch: usize,
    /// How many surviving old executions the narrow ownership probe will
    /// enumerate before falling back to the exact scan.
    ///
    /// The narrow probe asks "do any of THESE executions have a row here?",
    /// with one index probe each. So a single legal hold or long-running
    /// execution does not force a full ownership scan of every closed
    /// partition on every tick. Above this many survivors the scan is cheaper
    /// than the probes.
    pub owner_probe_cap: usize,
    /// Budget for the exact ownership scan that runs only when the cheap
    /// `created_at` probe cannot decide.
    ///
    /// Enforced as a `statement_timeout`. Exceeding it reports the partition as
    /// blocked and retries next tick. That is the fail-safe direction for a
    /// janitor: an unfinished proof of "nothing lives here" is not a proof.
    pub exact_scan_timeout: Duration,
}

impl Default for SweepOptions {
    fn default() -> Self {
        Self {
            max_drops: 32,
            max_attempts: 128,
            lock_timeout: Duration::from_secs(2),
            straggler_grace: None,
            straggler_batch: 1_000,
            owner_probe_cap: 1_000,
            exact_scan_timeout: Duration::from_secs(15),
        }
    }
}

/// What one sweep pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct SweepOutcome {
    /// Partitions dropped, oldest first.
    pub dropped: Vec<String>,
    /// Whether this pass stopped before every partition was considered,
    /// because it hit [`SweepOptions::max_drops`] or
    /// [`SweepOptions::max_attempts`].
    ///
    /// Not itself a problem — bounded passes that converge over successive
    /// ticks are the design. An operator reading a pass that dropped and
    /// blocked nothing needs to know which state that is. Either "the shard
    /// is clean", or "the pass ran out of budget before it looked at the
    /// rest".
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
    /// Partitions considered but left in place, each with the reason.
    ///
    /// A live execution still owns rows there, or the lock was not taken in
    /// time. The sweep reports them, so an operator can see *why* space is not
    /// coming back.
    pub blocked: Vec<String>,
    /// Orphan rows removed by the opt-in straggler fallback.
    pub straggler_rows_deleted: usize,
    /// The manifest key of each partition this pass exported and then
    /// dropped (issue #2009). Empty when no archiver is set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exported: Vec<String>,
    /// Where the NEXT pass should resume its evaluation: the cohort upper
    /// bound of the last partition this pass actually evaluated (dropped
    /// or blocked).
    ///
    /// A fixed oldest-first scan, restarted from the very
    /// beginning every call, cannot converge when the oldest
    /// [`SweepOptions::max_attempts`] partitions are permanently blocked.
    /// Say, by a legal hold, or a long-running execution spanning many
    /// old cohorts. Every pass would then re-spend its whole budget
    /// proving the same oldest partitions blocked. A droppable partition
    /// further along would never be reached.
    ///
    /// `None` when this pass reached the end of the partition list. That
    /// holds whether or not it was `truncated` on the way, as long as it
    /// got all the way there. The caller should pass `None` back next
    /// time, restarting from the oldest.
    ///
    /// `Some(instant)` when this pass stopped on budget before reaching
    /// the end. The caller should pass it back as `resume_after`. The
    /// next pass then skips straight past every partition at or before
    /// `instant`, instead of re-attempting the same blocked prefix.
    ///
    /// An instant, not a partition name. A name would go
    /// stale the moment the partition it names is dropped. That is the
    /// common case for the LAST attempted partition in a truncated pass,
    /// which is exactly the boundary this field exists to preserve.
    /// Comparing by boundary instant instead survives that. It needs no
    /// partition to still exist at that name, only the ordering the
    /// sweep already relies on (oldest first, by cohort upper bound).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_resume: Option<Timestamp>,
    /// The fixed horizon a multi-pass catch-up cycle must reach before
    /// [`Self::next_resume`] is allowed to reset to `None`.
    ///
    /// A backlog can gain an eligible partition at
    /// least as fast as the per-tick budget attempts one. That alone
    /// never lets `next_resume` reset on its own. Each pass's own fresh
    /// partition query grows a new eligible partition onto the tail.
    /// That happens at the same rate the cursor advances toward it. So
    /// "no partition left after the cursor, in THIS pass's own list"
    /// never becomes true. A partition left behind once the cursor
    /// passes it -- blocked by a transient owner-role gap or lock, say
    /// -- is then skipped forever. That holds even after whatever
    /// blocked it clears.
    ///
    /// The first pass of a catch-up cycle snapshots `now` as a FIXED
    /// target and returns it here. The caller persists it the same way
    /// it persists `next_resume`. It passes the target back as this
    /// pass's own `catch_up_target` argument. Every later pass in the
    /// cycle compares progress against that fixed instant, not its own
    /// moving tail. The cycle is then guaranteed to finish in a bounded
    /// number of ticks. That bound is proportional to the backlog size
    /// AT THE MOMENT the cycle started, not however large the live
    /// backlog grows meanwhile. `None` once the cursor reaches it, or
    /// the pass reaches the true end of its own list first. The next
    /// cycle, if one starts, snapshots a fresh target.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catch_up_target: Option<Timestamp>,
}
