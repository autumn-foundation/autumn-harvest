//! `WorkerConfig` setters for queues, shards, identity and replication.

use std::time::Duration;

use crate::types::ShardId;

use super::worker_config::{WorkerConfig, dedup_shard_assignments};

impl WorkerConfig {
    /// Replace the queue list.
    ///
    /// # Panics
    ///
    /// Panics if any of the provided queue names are empty strings.
    #[must_use]
    pub fn with_queues<'a>(mut self, queues: impl IntoIterator<Item = &'a str>) -> Self {
        self.queues = queues
            .into_iter()
            .map(|q| {
                assert!(!q.is_empty(), "queue name cannot be empty");
                q.to_owned()
            })
            .collect();
        self
    }

    /// Set per-queue dispatch weights for multi-queue worker fairness (issue #515).
    ///
    /// Each pair `(queue_name, weight)` assigns a relative dispatch probability
    /// to that queue. Under sustained saturation the empirical dispatch share
    /// per queue converges to `weight / sum(all_weights)`.
    ///
    /// Queues bound via [`with_queues`](Self::with_queues) but absent from this
    /// map default to weight **1**. A weight of **0** places the queue last
    /// (fallthrough-only). Calling this method with an empty iterator is a
    /// no-op and preserves the default unchanged behaviour.
    ///
    /// This method **merges** into any previously configured weights (consistent
    /// with [`with_labels`](Self::with_labels)). Repeated calls accumulate
    /// entries; a later entry for the same queue name overwrites the earlier one.
    #[must_use]
    pub fn with_queue_weights<S: Into<String>>(
        mut self,
        weights: impl IntoIterator<Item = (S, u32)>,
    ) -> Self {
        self.queue_weights
            .extend(weights.into_iter().map(|(k, v)| (k.into(), v)));
        self
    }

    /// Turn fairness keys on or off for this worker (issue #1976).
    ///
    /// With fairness keys on, each claim serves the keys of a queue in
    /// weighted round robin. A key with no override has weight `1`. Set a
    /// weight at runtime with [`crate::fairness_keys::set_fairness_weight`].
    /// See [`WorkerConfig::fairness_keys`].
    #[must_use]
    pub const fn with_fairness_keys(mut self, on: bool) -> Self {
        self.fairness_keys = on;
        self
    }

    /// Enable LISTEN/NOTIFY wakeups using a dedicated Postgres connection.
    #[must_use]
    pub fn with_notification_database_url(mut self, database_url: impl Into<String>) -> Self {
        self.notification_database_url = Some(database_url.into());
        self
    }

    /// Set per-shard LISTEN/NOTIFY notification URLs for multi-shard workers
    /// (issue #522).
    ///
    /// Each entry maps a shard ID to a Postgres URL. Shards not listed fall
    /// back to polling. The entries are additive — calling this method
    /// replaces the full list.
    #[must_use]
    pub fn with_shard_notification_database_urls(
        mut self,
        urls: impl IntoIterator<Item = (crate::types::ShardId, impl Into<String>)>,
    ) -> Self {
        self.shard_notification_database_urls = urls
            .into_iter()
            .map(|(shard, url)| (shard, url.into()))
            .collect();
        self
    }

    /// Override the cancellation grace period.
    ///
    /// After a workflow is cancelled, any running activity gets this long to
    /// notice cooperative cancellation (via [`crate::context::ActivityContext::is_cancelled`]
    /// or [`crate::context::ActivityContext::heartbeat`]) and unwind cleanly. If it is still
    /// running at the end of the grace period the worker aborts the handler
    /// task and marks the activity as cancelled.
    ///
    /// It also sets the drain's join window. A drain never aborts the
    /// handler. See [`WorkerConfig::shutdown_timeout`].
    ///
    /// A worker rejects a grace above
    /// [`crate::worker::MAX_CANCELLATION_GRACE_PERIOD`] (24 h) at startup.
    #[must_use]
    pub const fn with_cancellation_grace_period(mut self, grace_period: Duration) -> Self {
        self.cancellation_grace_period = grace_period;
        self
    }

    /// Assign which shards this worker is responsible for.
    ///
    /// An **empty** list means *auto*: cover every shard this process has a
    /// pool for (issue #961). It is **not** coerced to `[ShardId::new(0)]` —
    /// that coercion is what made a multi-shard worker silently single-shard.
    /// See [`resolve_shard_assignments`] for the full resolution rules.
    /// Duplicates are dropped — see [`dedup_shard_assignments`].
    #[must_use]
    pub fn with_shard_assignments(mut self, shards: impl IntoIterator<Item = ShardId>) -> Self {
        self.shard_assignments = dedup_shard_assignments(shards.into_iter().collect());
        self
    }

    /// Override the worker heartbeat interval (default 5 s).
    ///
    /// The management API classifies a worker as stale after
    /// `2 × worker_heartbeat_interval` without a heartbeat write.
    #[must_use]
    pub const fn with_worker_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.worker_heartbeat_interval = interval;
        self
    }

    /// Set the immutable build identifier for this worker (issue #171).
    ///
    /// Use a stable per-build token — a Git SHA, semver tag, or CI job ID.
    /// A worker without a build ID (the default empty string) cannot claim a
    /// task pinned to a build (issue #1805).
    #[must_use]
    pub fn with_build_id(mut self, build_id: impl Into<String>) -> Self {
        self.build_id = build_id.into();
        self
    }

    /// Set an optional human-readable deployment name (issue #171).
    ///
    /// For operator observability only — e.g. `"prod-blue"`, `"canary"`.
    /// Harvest does not use the deployment name for routing decisions.
    #[must_use]
    pub fn with_deployment_name(mut self, name: impl Into<String>) -> Self {
        self.deployment_name = Some(name.into());
        self
    }

    /// Override the per-query execution timeout (default 5 s, issue #234).
    ///
    /// When a query handler takes longer than this to complete, the engine
    /// terminates the handler and returns [`crate::error::HarvestError::QueryTimedOut`]
    /// to the caller.
    #[must_use]
    pub const fn with_query_timeout(mut self, timeout: Duration) -> Self {
        self.query_timeout = timeout;
        self
    }
    /// Force cross-region DR write-authority fencing on or off (issue #954).
    ///
    /// `true` sets [`DrFencing::Enabled`]. `false` sets [`DrFencing::Disabled`],
    /// which refuses to start on a database that carries a DR marker. Leave
    /// the default [`DrFencing::Auto`] unless you need one of those. See
    /// [`WorkerConfig::dr_fencing`].
    ///
    /// [`DrFencing::Enabled`]: crate::replication::DrFencing::Enabled
    /// [`DrFencing::Disabled`]: crate::replication::DrFencing::Disabled
    /// [`DrFencing::Auto`]: crate::replication::DrFencing::Auto
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    /// use autumn_harvest::replication::DrFencing;
    ///
    /// let config = WorkerConfig::default().with_dr_fencing(true);
    /// assert_eq!(config.dr_fencing, DrFencing::Enabled);
    /// ```
    #[must_use]
    pub const fn with_dr_fencing(mut self, enabled: bool) -> Self {
        self.dr_fencing = if enabled {
            crate::replication::DrFencing::Enabled
        } else {
            crate::replication::DrFencing::Disabled
        };
        self
    }

    /// Set the cross-region DR fencing mode (issue #1823).
    ///
    /// See [`WorkerConfig::dr_fencing`].
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    /// use autumn_harvest::replication::DrFencing;
    ///
    /// assert_eq!(WorkerConfig::default().dr_fencing, DrFencing::Auto);
    /// let config = WorkerConfig::default().with_dr_fencing_mode(DrFencing::Disabled);
    /// assert_eq!(config.dr_fencing, DrFencing::Disabled);
    /// ```
    #[must_use]
    pub const fn with_dr_fencing_mode(mut self, mode: crate::replication::DrFencing) -> Self {
        self.dr_fencing = mode;
        self
    }

    /// Set how much trailing watermark history the DR sampler keeps
    /// (issue #954).
    ///
    /// See [`WorkerConfig::replication_watermark_retain`]. This is the ceiling
    /// on the replication lag that can be *measured*. Raise it to ride out long
    /// standby stalls.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use std::time::Duration;
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default()
    ///     .with_replication_watermark_retain(Duration::from_secs(6 * 3600));
    /// assert_eq!(
    ///     config.replication_watermark_retain,
    ///     Duration::from_secs(6 * 3600)
    /// );
    /// ```
    #[must_use]
    pub const fn with_replication_watermark_retain(mut self, retain: Duration) -> Self {
        self.replication_watermark_retain = retain;
        self
    }

    /// Set the slot-name prefix identifying this shard's DR replication
    /// (issue #954).
    ///
    /// See [`WorkerConfig::replication_slot_prefix`]. Set this when your slots
    /// are not named `harvest_dr*`; leaving it wrong makes an unrelated
    /// walsender read as a healthy DR standby.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_replication_slot_prefix("dr_eu");
    /// assert_eq!(config.replication_slot_prefix, "dr_eu");
    /// ```
    #[must_use]
    pub fn with_replication_slot_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.replication_slot_prefix = prefix.into();
        self
    }

    /// Set the DR sampler cadence (issue #954).
    ///
    /// See [`WorkerConfig::replication_sample_interval`] — this is both the
    /// RPO's resolution floor and the bound on fence-detection latency.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use std::time::Duration;
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config =
    ///     WorkerConfig::default().with_replication_sample_interval(Duration::from_secs(5));
    /// assert_eq!(config.replication_sample_interval, Duration::from_secs(5));
    /// ```
    #[must_use]
    pub const fn with_replication_sample_interval(mut self, interval: Duration) -> Self {
        self.replication_sample_interval = interval;
        self
    }

    /// Set the interval of the database gauge samplers (issue #2668).
    ///
    /// See [`WorkerConfig::gauge_sample_interval`]. A zero interval
    /// fails `HarvestBuilder::build`.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use std::time::Duration;
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config =
    ///     WorkerConfig::default().with_gauge_sample_interval(Duration::from_secs(60));
    /// assert_eq!(config.gauge_sample_interval, Duration::from_secs(60));
    /// ```
    #[must_use]
    pub const fn with_gauge_sample_interval(mut self, interval: Duration) -> Self {
        self.gauge_sample_interval = interval;
        self
    }
}
