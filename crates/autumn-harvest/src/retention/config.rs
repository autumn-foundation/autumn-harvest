//! The retention configuration and its defaults.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use serde::Serialize;

use crate::types::ShardId;

use super::summary::SummaryPolicy;

const DEFAULT_TICK_INTERVAL: Duration = Duration::from_hours(1);
const DEFAULT_BATCH_SIZE: usize = 1_000;
pub(super) const MIN_MAX_AGE: Duration = Duration::from_secs(1);
pub(super) const MAX_MAX_AGE: Duration = Duration::from_hours(87600);
const DEFAULT_ARCHIVAL_TIMEOUT_SECS: u64 = 30;

/// Default idle window before an inert per-tenant rate-limit bucket is
/// collected (issue #1127): 7 days.
///
/// Seven days lets a weekly-cadence tenant keep its bucket across a quiet
/// weekend. It is short enough that the row of a one-off tenant does not
/// outlive its usefulness by months. The
/// collector is on by default because unbounded growth is a *bug*, not a
/// tuning preference. An opt-in fix fixes nothing for the deployments that do
/// not know they have the problem. Every swept row is provably inert (see
/// [`crate::queue::sweep_idle_rate_limit_buckets`]), and
/// [`RetentionConfig::without_rate_limit_bucket_gc`] turns it off outright.
pub const DEFAULT_RATE_LIMIT_BUCKET_RETENTION_SECS: u64 = 7 * 24 * 60 * 60;

/// Shortest configurable idle window for the rate-limit bucket GC (issue
/// #1127): 1 hour.
///
/// The floor is load-bearing, not decorative. The GC's interlock against a
/// concurrently-committing enqueue is that any `ensure_rate_limit_bucket` for a
/// stale bucket locks the row and refreshes `updated_at` (see
/// [`crate::queue::RATE_LIMIT_BUCKET_TOUCH_INTERVAL_SECS`]). A window shorter
/// than that touch interval would let a bucket become GC-eligible *without* the
/// ensure path having touched it, reopening the stranding race.
pub const MIN_RATE_LIMIT_BUCKET_RETENTION: Duration = Duration::from_hours(1);

/// Default age after which a terminal task row is deleted (issue #1811):
/// 7 days.
///
/// The janitor is on by default. History retention is off by default, so
/// without it finished `harvest_task_queue` rows stay forever. Two paths read
/// an old terminal row: the concurrency supersede scan, and a DLQ redrive
/// that revives an execution. The janitor keeps the rows those paths need.
/// [`RetentionConfig::without_terminal_task_gc`] turns it off.
pub const DEFAULT_TERMINAL_TASK_RETENTION_SECS: u64 = 7 * 24 * 60 * 60;

/// Shortest configurable age for the terminal-task janitor (issue #1811):
/// 1 hour.
///
/// The floor keeps a just-finished row visible to the triage routes
/// (`retry-now`, `fail-now`, `GET /admin/tasks/{id}/eligibility`) for at least
/// an hour. A late worker report is fenced on `state = 'RUNNING'`. It gets the
/// same lease-lost result for a deleted row as for a finished one.
pub const MIN_TERMINAL_TASK_RETENTION: Duration = Duration::from_hours(1);

/// Shortest grace period for the orphaned-blob sweep (issue #2123): 1 hour.
///
/// The grace period must outlast any write transaction. A writer uploads its
/// blobs first and commits the reference later. The sweep never deletes a
/// blob younger than the grace period.
pub const MIN_PAYLOAD_ORPHAN_GRACE: Duration = Duration::from_hours(1);

/// Configuration for the background retention job.
///
/// **Why does this exist?**
/// Workflow histories and audit logs can grow unbounded. This configuration allows operators
/// to define constraints for automatically pruning old, closed workflows and stale audit events
/// to prevent storage exhaustion.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::retention::RetentionConfig;
/// use std::time::Duration;
///
/// let config = RetentionConfig::with_max_age(Duration::from_secs(86400))
///     .with_audit_retention_days(30);
///
/// assert!(config.enabled());
/// ```
#[derive(Debug, Clone, Serialize)]
pub struct RetentionConfig {
    /// Maximum age in seconds for closed workflows before they are eligible for deletion.
    /// If `None`, workflow history retention is disabled.
    pub max_age_secs: Option<u64>,
    /// Per-workflow-type retention overrides keyed by registered workflow name,
    /// each mapping to its own max-age in seconds (matching `max_age_secs`).
    ///
    /// A completed execution whose `workflow_name` has an override is retained
    /// for that type's age instead of the global `max_age_secs`. A type with no
    /// override falls back to the global `max_age_secs`; if neither is set, that
    /// type is never deleted. Uses [`BTreeMap`] for deterministic ordering and
    /// serialization. Issue #737.
    pub overrides: BTreeMap<String, u64>,
    /// Per-tenant retention overrides keyed by tenant, each a max-age in
    /// seconds (issue #1977).
    ///
    /// The janitor matches the key against `harvest_workflow_executions.tenant`.
    /// Precedence is strict: a tenant override wins over a type override,
    /// which wins over the global `max_age_secs`. A run with no tenant, or a
    /// tenant with no override, falls back to the type and global ages. A
    /// legal hold still exempts a run.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tenant_overrides: BTreeMap<String, u64>,
    /// How often the background retention job wakes up to scan for expired data.
    pub tick_interval_secs: u64,
    /// The maximum number of records to process in a single transaction/batch.
    pub batch_size: usize,
    /// If `true`, the retention job simulates deletions and logs what would have been deleted
    /// without actually modifying the database.
    pub dry_run: bool,
    /// Audit log retention in days, independent of workflow-history retention.
    /// Defaults to 90 days (3 months). Set to 0 to disable audit purging.
    pub audit_retention_days: i64,
    /// Protect every unexported audit row, per shard (issue #1266).
    /// Defaults to `None` (disabled).
    ///
    /// `purge_old_audit_records` already refuses to delete an unexported row
    /// in two cases. The first case: a live cursor exists for the shard. The
    /// second case: this process has a sink configured.
    ///
    /// Both signals can be absent at once. This happens in a split
    /// web/worker deployment, before the worker's first successful tick on a
    /// shard. A fresh enablement has no tick yet. A newly added shard may
    /// also have no tick yet, if the worker cannot reach it. A shard being
    /// re-enabled after decommission has no tick yet either. In every one of
    /// these, retention finds no sink and no cursor row it can trust.
    ///
    /// `Some(exempt)` protects every shard not in `exempt`. `None` protects
    /// none. An empty set protects every shard.
    ///
    /// The exempt set exists for one reason. A fleet has more than one
    /// shard. This flag would otherwise apply to all of them at once.
    /// Decommissioning shard A must resume purging there. Doing that by
    /// disabling the whole flag would also strip protection from shard B,
    /// mid-bootstrap on the same sweep. Add A to the exempt set instead,
    /// and B stays protected.
    ///
    /// Like `is_configured`, an unexempted shard's flag overrides a
    /// retired cursor there too. Decommissioning that shard does not
    /// resume purging while it stays unexempted. Exempt it as part of
    /// that step. See `docs/audit-export.md`.
    pub protect_unexported_audit: Option<BTreeSet<ShardId>>,
    /// Schedule decisions retention in days.
    /// Defaults to 7 days. Set to 0 to disable schedule decision purging.
    pub schedule_decision_retention_days: i64,
    /// The timeout in seconds for executing the pre-retention archival hook.
    /// Defaults to 30 seconds.
    pub archival_timeout_secs: u64,
    /// Tiered/summary retention policy (issue #752).
    ///
    /// When `Some`, the history janitor first demotes each hard-deleted
    /// terminal execution into a compact `harvest_execution_summaries` row, in
    /// the same transaction as the delete. `None` (the default) is
    /// byte-for-byte identical to pre-#752 behavior: hard delete, no summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<SummaryPolicy>,
    /// Idle window after which an inert per-tenant rate-limit bucket is
    /// collected (issue #1127). `None` disables the sweep entirely.
    ///
    /// `harvest_rate_limit_buckets` rows are auto-registered `ON CONFLICT DO
    /// NOTHING`. Before this, nothing deleted them. So the two caller-keyed
    /// families grew one row per tenant forever: `dyn-rate:{expr}:{resolved}`
    /// (issue #699) and `start-throttle:{workflow}:{key}` (issue #607).
    /// Defaults to [`DEFAULT_RATE_LIMIT_BUCKET_RETENTION_SECS`].
    pub rate_limit_bucket_retention_secs: Option<u64>,
    /// Age after which a terminal `harvest_task_queue` row is deleted (issue
    /// #1811). `None` disables the janitor.
    ///
    /// It is independent of history retention, which is off by default.
    /// Defaults to [`DEFAULT_TERMINAL_TASK_RETENTION_SECS`].
    pub terminal_task_retention_secs: Option<u64>,
    /// Grace period of the orphaned-blob sweep in seconds (issue #2123).
    /// `None` disables the sweep. It is off by default.
    ///
    /// A write that rolls back after its payload upload leaves blobs with no
    /// `harvest_payload_refs` row. The sweep deletes a blob when it is older
    /// than this grace period and no shard references it. It needs a
    /// [`PayloadStore`](crate::payload_store::PayloadStore) that implements
    /// `list`, and a store that holds only harvest blobs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_orphan_grace_secs: Option<u64>,
    /// Partition maintenance for the opt-in partitioned `harvest_events`
    /// layout (issue #958).
    ///
    /// Applies only when the `harvest_events` of the shard is partitioned. The
    /// janitor probes the layout each tick. A deployment that has not opted in
    /// pays nothing and behaves byte-for-byte as before. So the engine
    /// automates partition creation and reclamation. No operator cron
    /// pre-creates future partitions, and no operator script drops expired ones.
    pub partitions: PartitionMaintenanceConfig,
}

/// Engine-automated partition maintenance settings (issue #958).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct PartitionMaintenanceConfig {
    /// Whether the retention janitor maintains partitions at all. Disabling it
    /// leaves an opted-in deployment with no partition creation and no
    /// reclamation, so it exists for incident response, not for tuning.
    pub enabled: bool,
    /// How many cohorts ahead of "now" to keep pre-created.
    pub lookahead_cohorts: u32,
    /// Maximum partitions dropped per tick. Each drop takes a brief
    /// `ACCESS EXCLUSIVE` lock on the parent. A bounded budget stops a backlog
    /// from holding the append path off. Successive ticks converge.
    pub max_drops_per_tick: usize,
    /// Maximum partitions *evaluated* per tick, dropped or not.
    ///
    /// `max_drops_per_tick` bounds successful drops, not the cost of finding
    /// them. A blocked partition can still cost a tier-3 scan up to
    /// `exact_scan_timeout_secs`. Without its own budget, one long-lived
    /// execution pinning many old cohorts can make a tick evaluate every
    /// closed partition. It would drop none, and spend the whole tick
    /// doing it.
    pub max_attempts_per_tick: usize,
    /// Seconds to wait for that lock before deferring a partition to the next
    /// tick. Failing fast is what protects the concurrent-p99 budget.
    pub drop_lock_timeout_secs: u64,
    /// Seconds the exact ownership scan may run before the sweeper gives up on
    /// a partition and retries next tick.
    ///
    /// Only reached when more old executions survive than
    /// `owner_probe_cap`; the narrow probe decides the normal case. Raise it
    /// for very large partitions, or narrow the cohort width.
    pub exact_scan_timeout_secs: u64,
    /// How many surviving old executions the narrow ownership probe will
    /// enumerate before falling back to the exact scan.
    pub owner_probe_cap: usize,
    /// Rows per straggler `DELETE` statement.
    pub straggler_batch: usize,
    /// Opt-in targeted `DELETE` of orphan rows in a cohort pinned by a
    /// long-running execution for longer than this many seconds.
    ///
    /// `None` (the default) means the janitor issues **zero** row-level deletes
    /// against `harvest_events`. Set it only when long-lived executions would
    /// otherwise pin their cohorts — and their siblings' rows — indefinitely.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub straggler_grace_secs: Option<u64>,
}

impl Default for PartitionMaintenanceConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            lookahead_cohorts: crate::partition::DEFAULT_LOOKAHEAD_COHORTS,
            max_drops_per_tick: crate::partition::SweepOptions::default().max_drops,
            max_attempts_per_tick: crate::partition::SweepOptions::default().max_attempts,
            drop_lock_timeout_secs: 2,
            exact_scan_timeout_secs: crate::partition::SweepOptions::default()
                .exact_scan_timeout
                .as_secs(),
            owner_probe_cap: crate::partition::SweepOptions::default().owner_probe_cap,
            straggler_batch: crate::partition::SweepOptions::default().straggler_batch,
            straggler_grace_secs: None,
        }
    }
}

impl PartitionMaintenanceConfig {
    /// Translate into the [`crate::partition::SweepOptions`] the sweeper takes.
    #[must_use]
    pub fn sweep_options(&self) -> crate::partition::SweepOptions {
        crate::partition::SweepOptions {
            max_drops: self.max_drops_per_tick,
            max_attempts: self.max_attempts_per_tick,
            lock_timeout: Duration::from_secs(self.drop_lock_timeout_secs.max(1)),
            exact_scan_timeout: Duration::from_secs(self.exact_scan_timeout_secs.max(1)),
            owner_probe_cap: self.owner_probe_cap,
            straggler_batch: self.straggler_batch,
            straggler_grace: self.straggler_grace_secs.map(Duration::from_secs),
        }
    }
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            max_age_secs: None,
            overrides: BTreeMap::new(),
            tenant_overrides: BTreeMap::new(),
            tick_interval_secs: DEFAULT_TICK_INTERVAL.as_secs(),
            batch_size: DEFAULT_BATCH_SIZE,
            dry_run: false,
            audit_retention_days: 90,
            protect_unexported_audit: None,
            schedule_decision_retention_days: 7,
            archival_timeout_secs: DEFAULT_ARCHIVAL_TIMEOUT_SECS,
            summary: None,
            rate_limit_bucket_retention_secs: Some(DEFAULT_RATE_LIMIT_BUCKET_RETENTION_SECS),
            terminal_task_retention_secs: Some(DEFAULT_TERMINAL_TASK_RETENTION_SECS),
            payload_orphan_grace_secs: None,
            partitions: PartitionMaintenanceConfig::default(),
        }
    }
}

impl RetentionConfig {
    /// Bootstraps a fresh configuration template that explicitly opts-in to the workflow retention features.
    #[must_use]
    pub fn with_max_age(max_age: Duration) -> Self {
        Self {
            max_age_secs: Some(max_age.as_secs()),
            ..Self::default()
        }
    }

    /// Register a per-workflow-type retention override (issue #737).
    ///
    /// The named workflow type is retained for `max_age` instead of the global
    /// `max_age`. Overrides are validated against the same
    /// `MIN_MAX_AGE..=MAX_MAX_AGE` bounds as the global `max_age` at build time.
    #[must_use]
    pub fn with_workflow_override(
        mut self,
        workflow_name: impl Into<String>,
        max_age: Duration,
    ) -> Self {
        self.overrides
            .insert(workflow_name.into(), max_age.as_secs());
        self
    }

    /// Bulk-register per-workflow-type retention overrides (issue #737).
    #[must_use]
    pub fn with_workflow_overrides<S: Into<String>>(
        mut self,
        iter: impl IntoIterator<Item = (S, Duration)>,
    ) -> Self {
        for (name, max_age) in iter {
            self.overrides.insert(name.into(), max_age.as_secs());
        }
        self
    }

    /// Register a per-tenant retention override (issue #1977).
    ///
    /// Every run whose stored tenant is `tenant` is kept for `max_age`. That
    /// age wins over a type override and over the global `max_age`.
    /// [`Self::validate`] applies the same bounds as a type override, and
    /// checks the key with [`crate::tenant::validate_tenant`].
    #[must_use]
    pub fn with_tenant_override(mut self, tenant: impl Into<String>, max_age: Duration) -> Self {
        self.tenant_overrides
            .insert(tenant.into(), max_age.as_secs());
        self
    }

    /// Register many per-tenant retention overrides (issue #1977).
    #[must_use]
    pub fn with_tenant_overrides<S: Into<String>>(
        mut self,
        iter: impl IntoIterator<Item = (S, Duration)>,
    ) -> Self {
        for (tenant, max_age) in iter {
            self.tenant_overrides
                .insert(tenant.into(), max_age.as_secs());
        }
        self
    }

    /// Override the audit log retention window.
    #[must_use]
    pub const fn with_audit_retention_days(mut self, days: i64) -> Self {
        self.audit_retention_days = days;
        self
    }

    /// Protect every unexported audit row on this process's sweeps, closing
    /// the split-deployment bootstrap window (issue #1266). Set `true` on
    /// every process in a split web/worker deployment.
    #[must_use]
    pub fn with_protect_unexported_audit(mut self, protect: bool) -> Self {
        self.protect_unexported_audit = if protect { Some(BTreeSet::new()) } else { None };
        self
    }

    /// Exempt one shard from `protect_unexported_audit` (issue #1266). Call
    /// this for a shard being decommissioned, so its purge can resume
    /// without also unprotecting every other shard in the fleet.
    #[must_use]
    pub fn excluding_shard_from_protect_unexported_audit(mut self, shard: ShardId) -> Self {
        if let Some(exempt) = &mut self.protect_unexported_audit {
            exempt.insert(shard);
        }
        self
    }

    /// Whether `protect_unexported_audit` covers this shard (issue #1266).
    /// `true` only when protection is enabled and the shard is not
    /// exempted.
    #[must_use]
    pub fn protects_unexported_audit(&self, shard: ShardId) -> bool {
        self.protect_unexported_audit
            .as_ref()
            .is_some_and(|exempt| !exempt.contains(&shard))
    }

    /// Override the schedule decision retention window.
    #[must_use]
    pub const fn with_schedule_decision_retention_days(mut self, days: i64) -> Self {
        self.schedule_decision_retention_days = days;
        self
    }

    /// Override the archival hook execution timeout.
    #[must_use]
    pub const fn with_archival_timeout_secs(mut self, secs: u64) -> Self {
        self.archival_timeout_secs = secs;
        self
    }

    /// Enable tiered/summary retention with an explicit policy (issue #752).
    #[must_use]
    pub const fn with_summary_retention(mut self, policy: SummaryPolicy) -> Self {
        self.summary = Some(policy);
        self
    }

    /// Enable tiered/summary retention with a `days`-day summary horizon
    /// (payload capture off). Shorthand for
    /// `with_summary_retention(SummaryPolicy::for_days(days))`.
    ///
    /// The summary horizon should **exceed** the history horizon
    /// ([`with_max_age`](Self::with_max_age)). A summary is created only when
    /// the history is deleted. With a summary window at or below the history
    /// window, the GC takes the summary almost immediately. A mismatch logs a
    /// one-time warning at [`RetentionRuntime::spawn`](crate::retention::RetentionRuntime::spawn).
    #[must_use]
    pub const fn with_summary_retention_days(mut self, days: u64) -> Self {
        self.summary = Some(SummaryPolicy::for_days(days));
        self
    }

    /// Enable tiered/summary retention keeping summaries forever (payload
    /// capture off).
    #[must_use]
    pub const fn with_summary_retention_unbounded(mut self) -> Self {
        self.summary = Some(SummaryPolicy::unbounded());
        self
    }

    /// The summary GC horizon as a [`Duration`], or `None` when summaries are
    /// disabled OR configured [`SummaryRetention::Unbounded`](crate::retention::SummaryRetention::Unbounded) (issue #752).
    #[must_use]
    pub fn summary_age(&self) -> Option<Duration> {
        self.summary.and_then(|p| p.retention_age())
    }

    /// Whether summary (tiered) retention is enabled at all (issue #752).
    #[must_use]
    pub const fn summary_enabled(&self) -> bool {
        self.summary.is_some()
    }

    /// Whether the summary GC pass should run this tick: a summary policy with a
    /// bounded (`For(_)`) horizon is set (issue #752). `Unbounded` summaries are
    /// never GC'd, so this is `false` for them.
    #[must_use]
    pub fn summary_gc_active(&self) -> bool {
        self.summary_age().is_some()
    }

    /// Read access to the tiered/summary retention policy (issue #752).
    #[must_use]
    pub const fn summary_policy(&self) -> Option<SummaryPolicy> {
        self.summary
    }

    /// Set the idle window for the rate-limit bucket GC (issue #1127).
    ///
    /// Validated against
    /// the [`MIN_RATE_LIMIT_BUCKET_RETENTION`] … `MAX_MAX_AGE` range at build
    /// time; an out-of-range window fails the build rather than silently
    /// clamping.
    #[must_use]
    pub const fn with_rate_limit_bucket_retention(mut self, window: Duration) -> Self {
        self.rate_limit_bucket_retention_secs = Some(window.as_secs());
        self
    }

    /// Disable the rate-limit bucket GC (issue #1127).
    ///
    /// The table then grows one row per tenant key forever, which is the
    /// pre-#1127 behavior — so this is for incident response, not tuning.
    #[must_use]
    pub const fn without_rate_limit_bucket_gc(mut self) -> Self {
        self.rate_limit_bucket_retention_secs = None;
        self
    }

    /// The rate-limit bucket GC's idle window, or `None` when it is off
    /// (issue #1127).
    #[must_use]
    pub fn rate_limit_bucket_retention(&self) -> Option<Duration> {
        self.rate_limit_bucket_retention_secs
            .map(Duration::from_secs)
    }

    /// Whether the rate-limit bucket GC pass should run this tick (issue
    /// #1127).
    #[must_use]
    pub const fn rate_limit_bucket_gc_active(&self) -> bool {
        self.rate_limit_bucket_retention_secs.is_some()
    }

    /// Set the age after which a terminal task row is deleted (issue #1811).
    ///
    /// `validate` rejects an age below [`MIN_TERMINAL_TASK_RETENTION`] or
    /// above `MAX_MAX_AGE`.
    #[must_use]
    pub const fn with_terminal_task_retention(mut self, age: Duration) -> Self {
        self.terminal_task_retention_secs = Some(age.as_secs());
        self
    }

    /// Disable the terminal-task janitor (issue #1811).
    ///
    /// Finished task rows then stay until history retention deletes their
    /// execution. With history retention off, they stay forever.
    #[must_use]
    pub const fn without_terminal_task_gc(mut self) -> Self {
        self.terminal_task_retention_secs = None;
        self
    }

    /// Turn on the orphaned-blob sweep with `grace` (issue #2123).
    ///
    /// Use it only with a store that implements
    /// [`PayloadStore::list`](crate::payload_store::PayloadStore::list) and
    /// holds only harvest blobs.
    #[must_use]
    pub const fn with_payload_orphan_grace(mut self, grace: Duration) -> Self {
        self.payload_orphan_grace_secs = Some(grace.as_secs());
        self
    }

    /// The orphaned-blob sweep's grace period, or `None` when it is off
    /// (issue #2123).
    #[must_use]
    pub fn payload_orphan_grace(&self) -> Option<Duration> {
        self.payload_orphan_grace_secs.map(Duration::from_secs)
    }

    /// Whether the orphaned-blob sweep runs this tick (issue #2123).
    #[must_use]
    pub const fn payload_orphan_sweep_active(&self) -> bool {
        self.payload_orphan_grace_secs.is_some()
    }

    /// The terminal-task janitor's age, or `None` when it is off (issue
    /// #1811).
    #[must_use]
    pub fn terminal_task_retention(&self) -> Option<Duration> {
        self.terminal_task_retention_secs.map(Duration::from_secs)
    }

    /// Whether the terminal-task janitor runs this tick (issue #1811).
    #[must_use]
    pub const fn terminal_task_gc_active(&self) -> bool {
        self.terminal_task_retention_secs.is_some()
    }

    /// Safely unpacks the raw configuration integer into a standard rust [`Duration`], gracefully
    /// handling systems where the feature is entirely turned off.
    #[must_use]
    pub fn max_age(&self) -> Option<Duration> {
        self.max_age_secs.map(Duration::from_secs)
    }

    /// Resolves the effective history max-age for a given workflow type (issue #737).
    ///
    /// Returns the per-type override if one is registered for `workflow_name`,
    /// otherwise the global `max_age`. Returns `None` when neither is set — in
    /// which case that type's history is never deleted.
    #[must_use]
    pub fn effective_max_age(&self, workflow_name: &str) -> Option<Duration> {
        self.overrides
            .get(workflow_name)
            .copied()
            .map(Duration::from_secs)
            .or_else(|| self.max_age())
    }

    /// Resolves the effective history max-age for one run (issue #1977).
    ///
    /// The order is: the override for `tenant`, then the override for
    /// `workflow_name`, then the global `max_age`. Returns `None` when none of
    /// them is set. The run is then never deleted.
    #[must_use]
    pub fn effective_max_age_for(
        &self,
        workflow_name: &str,
        tenant: Option<&str>,
    ) -> Option<Duration> {
        tenant
            .and_then(|t| self.tenant_overrides.get(t))
            .copied()
            .map(Duration::from_secs)
            .or_else(|| self.effective_max_age(workflow_name))
    }

    /// The smallest effective retention age across the global `max_age` and all
    /// per-type overrides (issue #737).
    ///
    /// This is the SQL candidate pre-filter age. The smallest age yields the
    /// cutoff closest to "now", a correct *superset* of every deletable row.
    /// Any row deletable under a type-specific age `age(T)` satisfies
    /// `completed_at < now - age(T) <= now - min_age`. The scanner then applies
    /// the exact per-type age to each candidate in Rust.
    ///
    /// Returns `None` iff the global `max_age` is unset *and* there are no
    /// type or tenant overrides.
    #[must_use]
    pub fn loosest_cutoff_age(&self) -> Option<Duration> {
        self.max_age()
            .into_iter()
            .chain(self.overrides.values().copied().map(Duration::from_secs))
            .chain(
                self.tenant_overrides
                    .values()
                    .copied()
                    .map(Duration::from_secs),
            )
            .min()
    }

    /// Returns `true` if workflow-history retention should run this tick.
    /// That is so when the global `max_age`, a per-type override (issue #737)
    /// or a per-tenant override (issue #1977) is set.
    #[must_use]
    pub fn history_retention_active(&self) -> bool {
        self.loosest_cutoff_age().is_some()
    }

    /// Read access to the per-workflow-type retention overrides (issue #737).
    #[must_use]
    pub const fn workflow_overrides(&self) -> &BTreeMap<String, u64> {
        &self.overrides
    }

    /// Read access to the per-tenant retention overrides, in seconds (issue
    /// #1977).
    #[must_use]
    pub const fn tenant_overrides(&self) -> &BTreeMap<String, u64> {
        &self.tenant_overrides
    }

    /// Translates the raw numeric tick value into a standard [`Duration`] for the scheduler loop.
    #[must_use]
    pub const fn tick_interval(&self) -> Duration {
        Duration::from_secs(self.tick_interval_secs)
    }

    /// Translates the raw archival timeout value into a standard [`Duration`] for timeout enforcement.
    #[must_use]
    pub const fn archival_timeout(&self) -> Duration {
        Duration::from_secs(self.archival_timeout_secs)
    }

    /// # Errors
    ///
    /// Returns an error string if `tick_interval_secs` is 0, `batch_size` is 0,
    /// or `max_age` is outside the allowed range.
    pub fn validate(&self) -> Result<(), String> {
        if self.tick_interval_secs == 0 {
            return Err("tick_interval must be >= 1s".to_string());
        }
        if self.batch_size == 0 {
            return Err("batch_size must be >= 1".to_string());
        }
        if self.archival_timeout_secs == 0 {
            return Err("archival_timeout_secs must be >= 1s".to_string());
        }
        if let Some(max_age) = self.max_age()
            && !(MIN_MAX_AGE..=MAX_MAX_AGE).contains(&max_age)
        {
            return Err(format!(
                "max_age must be between {}s and {}s",
                MIN_MAX_AGE.as_secs(),
                MAX_MAX_AGE.as_secs()
            ));
        }
        // Each per-type override has the same bounds as the global max_age. An
        // out-of-range override fails the build, not a silent clamp (issue
        // #737, AC5).
        for (name, secs) in &self.overrides {
            let age = Duration::from_secs(*secs);
            if !(MIN_MAX_AGE..=MAX_MAX_AGE).contains(&age) {
                return Err(format!(
                    "retention override for '{name}' must be between {}s and {}s",
                    MIN_MAX_AGE.as_secs(),
                    MAX_MAX_AGE.as_secs()
                ));
            }
        }
        // A tenant override has the type-override bounds (issue #1977). Its
        // key must be a valid tenant key, or no run can ever match it.
        for (tenant, secs) in &self.tenant_overrides {
            if let Err(e) = crate::tenant::validate_tenant(tenant) {
                return Err(format!("retention tenant override {tenant:?}: {e}"));
            }
            let age = Duration::from_secs(*secs);
            if !(MIN_MAX_AGE..=MAX_MAX_AGE).contains(&age) {
                return Err(format!(
                    "retention override for tenant {tenant:?} must be between {}s and {}s",
                    MIN_MAX_AGE.as_secs(),
                    MAX_MAX_AGE.as_secs()
                ));
            }
        }
        // The summary GC horizon is bounded by the same range as `max_age`
        // (issue #752). `Unbounded` needs no bound. An out-of-range horizon
        // fails the build rather than silently clamping.
        if let Some(age) = self.summary_age()
            && !(MIN_MAX_AGE..=MAX_MAX_AGE).contains(&age)
        {
            return Err(format!(
                "summary retention must be between {}s and {}s",
                MIN_MAX_AGE.as_secs(),
                MAX_MAX_AGE.as_secs()
            ));
        }
        // The rate-limit bucket GC window has its own, higher floor (issue
        // #1127). Below it, a bucket can go GC-eligible before the ensure path
        // locks it. That reopens the stranding race. Fails the build, not a
        // clamp, like every other horizon here.
        if let Some(window) = self.rate_limit_bucket_retention()
            && !(MIN_RATE_LIMIT_BUCKET_RETENTION..=MAX_MAX_AGE).contains(&window)
        {
            return Err(format!(
                "rate_limit_bucket_retention must be between {}s and {}s",
                MIN_RATE_LIMIT_BUCKET_RETENTION.as_secs(),
                MAX_MAX_AGE.as_secs()
            ));
        }
        // The terminal-task janitor has its own floor (issue #1811). A late
        // worker report must still find its row.
        if let Some(age) = self.terminal_task_retention()
            && !(MIN_TERMINAL_TASK_RETENTION..=MAX_MAX_AGE).contains(&age)
        {
            return Err(format!(
                "terminal_task_retention must be between {}s and {}s",
                MIN_TERMINAL_TASK_RETENTION.as_secs(),
                MAX_MAX_AGE.as_secs()
            ));
        }
        // The orphan sweep deletes data, so its grace has a floor (issue #2123).
        if let Some(grace) = self.payload_orphan_grace()
            && !(MIN_PAYLOAD_ORPHAN_GRACE..=MAX_MAX_AGE).contains(&grace)
        {
            return Err(format!(
                "payload_orphan_grace must be between {}s and {}s",
                MIN_PAYLOAD_ORPHAN_GRACE.as_secs(),
                MAX_MAX_AGE.as_secs()
            ));
        }
        // `EnableOptions::validate` (issue #958) rejects a zero lookahead at
        // enable time for exactly this reason: it leaves every append landing
        // in the DEFAULT partition. `PartitionMaintenanceConfig` must refuse
        // the same value at runtime, or a deployment could enable with a sane
        // lookahead and then configure maintenance to pre-create nothing.
        if self.partitions.enabled && self.partitions.lookahead_cohorts == 0 {
            return Err(
                "partitions.lookahead_cohorts must be at least 1; with no lookahead every \
                 append lands in the DEFAULT partition and reclamation stalls"
                    .to_string(),
            );
        }
        Ok(())
    }

    /// Returns `true` if any retention feature is enabled. The features are:
    ///
    /// - workflow-history retention, global or per type;
    /// - audit-log purging;
    /// - schedule-decision purging;
    /// - bounded summary GC (issue #752);
    /// - partition maintenance (issue #958);
    /// - the idle rate-limit-bucket GC (issue #1127);
    /// - the terminal-task janitor (issue #1811);
    /// - the orphaned-blob sweep (issue #2123).
    ///
    /// Per-workflow-type overrides count as enabling workflow-history retention
    /// even when the global `max_age` is unset (issue #737), so an
    /// overrides-only configuration still spawns the janitor. Per-tenant
    /// overrides count the same way (issue #1977).
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.max_age_secs.is_some()
            || !self.overrides.is_empty()
            || !self.tenant_overrides.is_empty()
            || self.audit_retention_days > 0
            || self.schedule_decision_retention_days > 0
            // A bounded summary policy spawns the janitor so its GC pass runs
            // even if the history horizon was later removed (issue #752).
            || self.summary_gc_active()
            // Partition maintenance is work in its own right, not a rider on
            // history retention (issue #958). A deployment can turn every
            // retention horizon off: `audit_retention_days = 0`,
            // `schedule_decision_retention_days = 0`, no history or summary
            // age. Without this, `partitions.enabled` reads `true` while the
            // runtime never spawns to honour it. On an opted-in partitioned
            // shard the lookahead window then expires, every subsequent append
            // lands in the DEFAULT partition, and no cohort is ever reclaimed.
            //
            // Note what this does NOT do: partition *creation* is not
            // reclamation, so it must keep running even for an operator who
            // deliberately retains everything forever. This newly spawns only
            // for deployments that switched every horizon off, the broken case.
            // The stock config (`audit_retention_days: 90`) already spawned.
            || self.partitions.enabled
            // Issue #1127: the bucket GC is work in its own right too. Without
            // this, a deployment with every other horizon off reads
            // `rate_limit_bucket_retention_secs` as configured. The runtime
            // never spawns to honour it, and the table keeps growing one row
            // per tenant key.
            || self.rate_limit_bucket_gc_active()
            // Issue #1811: the terminal-task janitor is work in its own right.
            // Without this clause, a config with every other pass off never
            // spawns the runtime, and finished task rows stay forever.
            || self.terminal_task_gc_active()
            // Issue #2123: the orphan sweep is work in its own right.
            || self.payload_orphan_sweep_active()
    }
}
