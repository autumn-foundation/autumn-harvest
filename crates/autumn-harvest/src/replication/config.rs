//! Process-global DR configuration and the fencing mode.

use std::sync::RwLock;

use crate::types::ShardId;

/// The DR knobs, published once per process.
///
/// These live beside [`FenceRegistry`](super::FenceRegistry), not on `WorkerRuntimeConfig`, for the
/// reason of `crate::mutex::set_mutex_lease_ttl`. The runtime config is built
/// literally at ~50 call sites. Three new required fields would be 50
/// mechanical edits that obscure the real change. It is also the more coherent
/// home. The pin these knobs govern is *already* process-global. The persist
/// assert must reach 100+ `append_events` call sites without a config in hand.
///
/// Published by `From<WorkerConfig> for WorkerRuntimeConfig`, which is the
/// single choke point every worker's configuration passes through.
// Deliberately NOT `#[non_exhaustive]`. That attribute forbids external
// struct-expression construction, `..Default::default()` included. Then no
// downstream crate could build one for the public `set_dr_config`. Every field
// is `pub` and the type is `Copy`. Growing it is an accepted breaking change,
// so that the setter stays usable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrConfig {
    /// How this process decides whether to fence (issue #1823).
    pub fencing: DrFencing,
    /// DR sampler cadence: the RPO's resolution floor and the bound on
    /// fence-detection latency.
    pub sample_interval: std::time::Duration,
    /// Trailing watermark retention: the ceiling on measurable lag.
    pub watermark_retain: std::time::Duration,
    /// Slot-name prefix identifying **this shard's DR replication**.
    ///
    /// Without it, every walsender for the shard database counts as a DR
    /// standby. That includes an unrelated logical-decoding consumer such as a
    /// CDC pipeline. A shard with CDC attached then reports itself protected
    /// while its real cross-region subscriber is disconnected. And
    /// `harvest_replication_down` never fires. That is the most dangerous
    /// false negative for this feature.
    ///
    /// Defaults to `harvest_dr`, which is the naming the topology doc's setup
    /// SQL prescribes (`harvest_dr_shard0`, ...). Deployments that name their
    /// slots otherwise must set this — including physical ones, whose slot
    /// should carry the same prefix.
    pub slot_prefix: String,
}

impl Default for DrConfig {
    /// Fencing in [`DrFencing::Auto`] mode. A database with no DR marker runs
    /// the byte-for-byte pre-#954 runtime.
    fn default() -> Self {
        Self {
            fencing: DrFencing::Auto,
            sample_interval: std::time::Duration::from_secs(15),
            watermark_retain: std::time::Duration::from_secs(3600),
            slot_prefix: DEFAULT_DR_SLOT_PREFIX.to_string(),
        }
    }
}

/// The slot-name prefix `docs/cross-region-dr.md`'s setup SQL prescribes.
pub const DEFAULT_DR_SLOT_PREFIX: &str = "harvest_dr";

/// How a process decides whether to fence its writes (issue #1823).
///
/// The fence used to be opt-in per process. A process started without it
/// could write to a demoted primary after a failover. `Auto` closes that gap:
/// a process on a DR database fences itself with no setting at all.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrFencing {
    /// Fence when a shard database carries a DR marker. See [`DrMarkers`].
    #[default]
    Auto,
    /// Always fence. Provision the generation row when it is absent.
    Enabled,
    /// Never fence. A shard database with a DR marker refuses this process.
    Disabled,
}

impl DrFencing {
    /// Decide whether to fence, from whether any shard has a DR marker.
    ///
    /// # Errors
    ///
    /// A message for the operator when the mode disagrees with the database:
    /// [`Self::Disabled`] on a database that carries a DR marker. The process
    /// must refuse to start. An unfenced writer on a DR database is the
    /// split-brain hazard the fence exists to stop.
    pub fn resolve(self, dr_configured: bool) -> Result<bool, String> {
        match (self, dr_configured) {
            (Self::Auto, found) => Ok(found),
            (Self::Enabled, _) => Ok(true),
            (Self::Disabled, false) => Ok(false),
            (Self::Disabled, true) => Err(
                "DR fencing is Disabled, but a shard database carries a DR marker (a \
                 harvest_shard_generation row, a DR replication slot or a DR subscription). An \
                 unfenced process could write to a demoted primary after a failover. Delete \
                 the with_dr_fencing(false) or with_dr_fencing_mode(DrFencing::Disabled) call, \
                 or replace it with with_dr_fencing_mode(DrFencing::Auto)."
                    .to_string(),
            ),
        }
    }
}

/// What a direct-database admin write changes (issue #1823).
///
/// The kind decides whether the write may run on a logical standby.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminWrite {
    /// Schema only, such as partition DDL. Logical replication carries no
    /// DDL, so the docs run it on both sides. Allowed on a logical standby.
    SchemaOnly,
    /// Rows, such as a shard rebalance. On a logical standby it would collide
    /// with replicated rows. Refused on any standby.
    Data,
}

/// What a startup probe found in one shard database (issue #1823).
///
/// Any one signal means DR is configured for the database.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DrMarkers {
    /// The shards that have a `harvest_shard_generation` row here.
    pub generation_shards: Vec<ShardId>,
    /// Replication slots with the DR prefix, scoped like the RPO metric.
    pub dr_slots: i64,
    /// Subscriptions in this database whose name or slot name has the DR
    /// prefix. A subscription may have any local name, but its slot is the
    /// one the DR setup names.
    pub dr_subscriptions: i64,
    /// Every subscription in this database, whatever its name.
    ///
    /// Not a DR marker by itself. A direct-database data write refuses any
    /// subscriber, because the CLI cannot know a custom DR prefix.
    pub subscriptions: i64,
    /// Whether the server is a physical standby (`pg_is_in_recovery()`).
    pub in_recovery: bool,
}

impl DrMarkers {
    /// Whether any DR signal is present.
    ///
    /// Recovery alone is not a signal. A plain read replica is not DR.
    #[must_use]
    pub const fn is_dr(&self) -> bool {
        !self.generation_shards.is_empty() || self.dr_slots > 0 || self.dr_subscriptions > 0
    }

    /// Whether this database is a DR standby that has not been promoted.
    ///
    /// A subscription means a logical standby, whatever its name. `Enabled`
    /// exists for replication that does not use the DR prefix, and the
    /// tables of a subscriber stay writable. Recovery means a physical
    /// standby. No fenced Harvest process may start on either. The runbook
    /// starts workers only after promotion.
    #[must_use]
    pub const fn is_standby(&self) -> bool {
        self.in_recovery || self.subscriptions > 0
    }
}

static DR_CONFIG: RwLock<Option<DrConfig>> = RwLock::new(None);

/// Publish this process's DR configuration.
///
/// Called from `From<WorkerConfig> for WorkerRuntimeConfig`. Last write wins.
/// Two workers in one process with different DR settings are a
/// misconfiguration, and this does not paper over it. The registry it governs
/// is process-global too, so no per-worker answer is coherent.
pub fn set_dr_config(config: DrConfig) {
    let mut config = config;
    // Mirrors `crate::mutex::set_mutex_lease_ttl`, which rejects degenerate
    // durations for the same reason. A zero interval turns the sampler's
    // `tokio::time::sleep(interval)` into a hot loop. Each iteration issues
    // several queries per shard, against the database a failover depends on.
    if config.sample_interval.is_zero() {
        tracing::warn!(
            "replication_sample_interval of zero would spin the DR sampler; using {:?}",
            DrConfig::default().sample_interval
        );
        config.sample_interval = DrConfig::default().sample_interval;
    }
    let mut guard = DR_CONFIG
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = Some(config);
    drop(guard);
}

/// This process's DR configuration, or the fencing-off default.
#[must_use]
pub fn dr_config() -> DrConfig {
    let guard = DR_CONFIG
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let found = guard.clone().unwrap_or_default();
    drop(guard);
    found
}
