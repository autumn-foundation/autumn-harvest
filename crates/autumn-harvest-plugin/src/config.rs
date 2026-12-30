//! Configuration management for the Harvest plugin (embedded, split, or external modes).

use std::path::{Path, PathBuf};

use autumn_harvest::dispatch::DEFAULT_DISPATCH_RECONCILE_BATCH;
use autumn_web::config::{ConfigError, DatabaseConfig, Env, OsEnv, normalize_profile_name};
use serde::Deserialize;

/// The top-level table of `autumn.toml` that holds Harvest configuration.
///
/// Autumn's config schema is closed. Under `server.strict_config`, an unknown
/// top-level table stops the boot. The `prod` profile turns that check on
/// (since autumn-web 0.9). `HarvestPlugin` declares this root to Autumn, so the
/// check accepts `[harvest]` and leaves its contents to Harvest.
pub const HARVEST_CONFIG_ROOT: &str = "harvest";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum HarvestMode {
    #[default]
    Embedded,
    Split,
    External,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HarvestDatabaseConfig {
    pub url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarvestOutboxConfig {
    pub enabled: bool,
    pub batch_size: i64,
    pub poll_interval_ms: u64,
    pub claim_ttl_ms: u64,
    pub base_retry_delay_ms: u64,
    pub max_retry_delay_ms: u64,
}

/// Tunables for the batch-operations executor (issue #102).
///
/// `concurrency` caps the number of in-flight per-target operations so a
/// 10k-target batch cannot monopolise the connection pool. `tick_interval_ms`
/// is how often the background loop wakes up to scan for new open jobs;
/// the same loop drains in-progress jobs synchronously within a tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarvestBatchConfig {
    pub concurrency: u32,
    pub tick_interval_ms: u64,
}

/// Readiness and health endpoint behavior.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HarvestReadinessConfig {
    /// When true, `/health` and `/health/ready` return 503 unless
    /// writable/candidate shards are ready.
    pub require_shard_readiness: bool,
}

/// The processes that run the retention janitor (issue #2478).
///
/// `HarvestBuilder::retention` sets what retention deletes. This value sets
/// where it runs. The TOML key is `[harvest.retention] run_on`. The
/// environment variable is `AUTUMN_HARVEST_RETENTION__RUN_ON`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum RetentionRunOn {
    /// The default. An explicit `scheduler_enabled` moves retention with
    /// it. With none, the `harvest.maintenance` capability of the role
    /// decides. A `web` role runs no retention.
    #[default]
    Scheduler,
    /// Run retention on each process. This is the behaviour before issue
    /// #2478. Row leases keep concurrent janitors correct.
    All,
}

impl RetentionRunOn {
    /// The config value, as an operator writes it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scheduler => "scheduler",
            Self::All => "all",
        }
    }
}

impl std::fmt::Display for RetentionRunOn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The `[harvest.retention]` section (issue #2478).
///
/// It holds the placement only. The policy is Rust-only, on
/// `HarvestBuilder::retention`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HarvestRetentionConfig {
    /// The processes that run the retention janitor.
    pub run_on: RetentionRunOn,
}

/// The `[harvest.tls]` section (issue #2866).
///
/// `key_exchange` sets the TLS key exchange policy of every client that
/// Harvest opens: Postgres, Redis and HTTP. The environment variable is
/// `AUTUMN_HARVEST_TLS__KEY_EXCHANGE`. See [`autumn_harvest::pq_tls::KxPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HarvestTlsConfig {
    /// `prefer-hybrid` (the default) or `require-pq`.
    pub key_exchange: autumn_harvest::pq_tls::KxPolicy,
}

impl HarvestTlsConfig {
    /// Apply the operator config files and the environment over this code
    /// config. `HarvestEmbedding::start` calls it, as `HarvestPlugin` reads
    /// the whole runtime config.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when a file cannot be read or parsed, or a
    /// value or key is unknown.
    pub fn with_operator_overrides(mut self, env: &dyn Env) -> Result<Self, ConfigError> {
        for path in operator_config_paths(env) {
            if let Some(key_exchange) = load_tls_section(&path)?.and_then(|tls| tls.key_exchange) {
                self.key_exchange = key_exchange;
            }
        }
        self.apply_env_overrides(env)?;
        Ok(self)
    }

    fn apply_env_overrides(&mut self, env: &dyn Env) -> Result<(), ConfigError> {
        if let Ok(key_exchange) = env.var("AUTUMN_HARVEST_TLS__KEY_EXCHANGE") {
            self.key_exchange =
                parse_key_exchange("AUTUMN_HARVEST_TLS__KEY_EXCHANGE", &key_exchange)?;
        }
        Ok(())
    }
}

/// The `[harvest.worker]` section (issue #2479).
///
/// It narrows the queues that the worker of this process polls. Code
/// declares the full set with `WorkerConfig::with_queues`. See
/// [`crate::worker_queues`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HarvestWorkerConfig {
    /// The queues that this process polls. Each name must be declared in
    /// code. An empty list means "not set". The role pin then applies, if it
    /// names a declared queue. Otherwise the worker polls each declared
    /// queue.
    pub queues: Vec<String>,
}

impl HarvestWorkerConfig {
    /// Apply the operator settings over this code value (issue #2479).
    ///
    /// The sources and their precedence are those of
    /// [`HarvestStartupConfig::with_operator_overrides`]. Only
    /// `[harvest.worker]` and its variable are read. A source that names no
    /// list keeps the code value.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when a config file cannot be read or parsed,
    /// or when a queue name is blank.
    pub fn with_operator_overrides(mut self, env: &dyn Env) -> Result<Self, ConfigError> {
        for path in operator_config_paths(env) {
            if let Some(worker) = load_worker_section(&path)? {
                self.apply_partial(worker);
            }
        }
        self.apply_env_overrides(env)?;
        self.validate()?;
        Ok(self)
    }

    fn apply_partial(&mut self, partial: PartialHarvestWorkerConfig) {
        if let Some(queues) = partial.queues {
            self.queues = queues;
        }
    }

    /// An empty value clears the list, as for `AUTUMN_JOBS__PIN`.
    ///
    /// The name follows the Autumn form `AUTUMN_<section>__<key>`. The other
    /// Harvest sections use `AUTUMN_HARVEST_<SECTION>__<KEY>`, so an operator
    /// can write that form by mistake. Nothing would read it, so it stops
    /// the boot and names the right variable.
    fn apply_env_overrides(&mut self, env: &dyn Env) -> Result<(), ConfigError> {
        if env.var("AUTUMN_HARVEST_WORKER__QUEUES").is_ok() {
            return Err(ConfigError::Validation(
                "AUTUMN_HARVEST_WORKER__QUEUES is not a Harvest variable; set \
                 AUTUMN_HARVEST__WORKER__QUEUES instead"
                    .to_owned(),
            ));
        }
        if let Ok(queues) = env.var("AUTUMN_HARVEST__WORKER__QUEUES") {
            self.queues = crate::worker_queues::parse_env_list(&queues);
        }
        Ok(())
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if self.queues.iter().any(|name| name.trim().is_empty()) {
            return Err(ConfigError::Validation(format!(
                "{} has a blank queue name",
                crate::worker_queues::WORKER_QUEUES_KEY
            )));
        }
        Ok(())
    }
}

/// Highest accepted `harvest.redis.poll_interval_ms`.
///
/// The value is the wait of one blocking read. The worker checks shutdown and
/// the reconcile clock between reads, so a longer wait delays both.
const REDIS_POLL_INTERVAL_CEILING_MS: u64 = 5_000;

/// Lowest accepted `harvest.redis.visibility_timeout_ms`.
///
/// The timeout must outlast one Postgres claim. A shorter value lets a peer
/// recover a reference the owning worker is still claiming, which costs a
/// duplicate claim attempt on every reference.
const REDIS_VISIBILITY_TIMEOUT_FLOOR_MS: u64 = 1_000;

/// Redis dispatch channel settings (issue #1312).
///
/// The channel carries references to claimable `harvest_task_queue` rows.
/// Postgres stays the source of truth. `url` is the switch: `None` leaves
/// every worker on the Postgres claim path, which is the default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarvestRedisConfig {
    /// Redis connection URL. `None` disables Redis dispatch.
    pub url: Option<String>,
    /// Prefix for every key the channel owns.
    pub key_prefix: String,
    /// Redis Streams consumer group the workers join.
    pub consumer_group: String,
    /// Time a delivered reference may stay unacked before recovery.
    pub visibility_timeout_ms: u64,
    /// Wait for one blocking read when the channel is idle.
    pub poll_interval_ms: u64,
    /// Interval for the reconcile sweep over due `PENDING` rows.
    pub reconcile_interval_ms: u64,
    /// Row cap for one reconcile sweep per queue (issue #1429).
    pub reconcile_batch: usize,
}

/// What to do when workflow-type reachability finds an orphaned type at
/// startup (issue #700 AC4).
///
/// An *orphaned* type has ≥1 non-terminal execution whose `#[workflow]` handler
/// this build no longer registers. Those runs would wedge in permanent replay
/// failure. This action defaults to `Warn` (non-breaking): mixed fleets
/// mid-rollout must not crash-loop just because an old handler was removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum OrphanStartupAction {
    /// Skip the check entirely.
    Off,
    /// Log a warning naming the orphaned types, then continue (default).
    #[default]
    Warn,
    /// Refuse startup (return an error) when orphaned types are present and the
    /// cross-shard report is complete. A partial/unavailable report degrades to
    /// `Warn` so a transient shard outage never crash-loops boot.
    Fail,
}

/// Boot-time startup gates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HarvestStartupConfig {
    /// Action to take when orphaned workflow types are detected at startup.
    pub orphaned_workflows: OrphanStartupAction,
}

impl HarvestStartupConfig {
    /// Apply the operator settings over this code value (issue #1613).
    ///
    /// The sources are `autumn.toml`, then `autumn-{profile}.toml`, then
    /// `AUTUMN_HARVEST_STARTUP__ORPHANED_WORKFLOWS`. This is the precedence of
    /// [`HarvestRuntimeConfig::load`]. A setting that no source names keeps
    /// the code value. A plain `load()` would reset a code `fail` to `warn`.
    ///
    /// Only `[harvest.startup]` and its variable are read. An invalid value in
    /// another setting does not block this overlay. A file that is not valid
    /// TOML does block it.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when a config file cannot be read or parsed,
    /// or when a startup value is invalid. A typo must not become `warn`.
    /// A parse error names the file only. It does not quote the file, which
    /// can hold a database password.
    pub fn with_operator_overrides(mut self, env: &dyn Env) -> Result<Self, ConfigError> {
        for path in operator_config_paths(env) {
            if let Some(startup) = load_startup_section(&path)? {
                self.apply_partial(startup);
            }
        }
        self.apply_env_overrides(env)?;
        Ok(self)
    }

    const fn apply_partial(&mut self, partial: PartialHarvestStartupConfig) {
        if let Some(orphaned_workflows) = partial.orphaned_workflows {
            self.orphaned_workflows = orphaned_workflows;
        }
    }

    fn apply_env_overrides(&mut self, env: &dyn Env) -> Result<(), ConfigError> {
        if let Ok(orphaned_workflows) = env.var("AUTUMN_HARVEST_STARTUP__ORPHANED_WORKFLOWS") {
            self.orphaned_workflows = parse_orphan_startup_action(
                "AUTUMN_HARVEST_STARTUP__ORPHANED_WORKFLOWS",
                &orphaned_workflows,
            )?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarvestRuntimeConfig {
    pub mode: HarvestMode,
    /// Run the local worker. `None` follows the process role (issue #2477).
    /// See [`crate::process_role`].
    pub worker_enabled: Option<bool>,
    /// Run the local scheduler. `None` follows the process role (issue #2477).
    pub scheduler_enabled: Option<bool>,
    pub database: HarvestDatabaseConfig,
    pub outbox: HarvestOutboxConfig,
    pub batch: HarvestBatchConfig,
    pub readiness: HarvestReadinessConfig,
    pub startup: HarvestStartupConfig,
    pub redis: HarvestRedisConfig,
    /// Where the retention janitor runs (issue #2478).
    pub retention: HarvestRetentionConfig,
    /// The queues that the worker polls (issue #2479).
    pub worker: HarvestWorkerConfig,
    /// The TLS key exchange policy (issue #2866).
    pub tls: HarvestTlsConfig,
}

impl HarvestRuntimeConfig {
    /// Load Harvest runtime configuration from Autumn config files and process environment.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when config files cannot be read or parsed, environment overrides
    /// are invalid, or the resulting topology configuration is not valid.
    pub fn load() -> Result<Self, ConfigError> {
        Self::load_with_env(&OsEnv)
    }

    /// Load Harvest runtime configuration using an explicit environment provider.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when config files cannot be read or parsed, environment overrides
    /// are invalid, or the resulting topology configuration is not valid.
    pub fn load_with_env(env: &dyn Env) -> Result<Self, ConfigError> {
        let mut config = Self::default();
        for root in load_operator_roots(env)? {
            reject_sqlite_section_without_feature(&root.harvest.sqlite)?;
            config.apply_partial(root.harvest);
        }
        reject_sqlite_env_without_feature(env)?;
        config.apply_env_overrides(env)?;
        config.validate()?;
        Ok(config)
    }

    /// Resolve the worker and scheduler switches for `role` (issue #2477).
    ///
    /// `role` is the Autumn process role, or `None` with no `AppState`.
    #[must_use]
    pub fn process_switches(
        &self,
        role: Option<&autumn_web::config::Role>,
    ) -> crate::process_role::ProcessSwitches {
        crate::process_role::ProcessSwitches::resolve(
            self.worker_enabled,
            self.scheduler_enabled,
            role,
        )
    }

    /// The explicit switch of each Harvest runtime.
    ///
    /// `retention_enabled` is `RetentionConfig::enabled` of the build.
    #[must_use]
    pub const fn loop_switches(
        &self,
        retention_enabled: bool,
    ) -> crate::process_role::LoopSwitches {
        crate::process_role::LoopSwitches::new(
            self.worker_enabled,
            self.scheduler_enabled,
            retention_enabled,
            self.retention.run_on,
        )
    }

    fn apply_partial(&mut self, partial: PartialHarvestRuntimeConfig) {
        if let Some(mode) = partial.mode {
            self.mode = mode;
        }
        if let Some(worker_enabled) = partial.worker_enabled {
            self.worker_enabled = Some(worker_enabled);
        }
        if let Some(scheduler_enabled) = partial.scheduler_enabled {
            self.scheduler_enabled = Some(scheduler_enabled);
        }
        if let Some(url) = partial.database.url {
            self.database.url = Some(url);
        }
        if let Some(enabled) = partial.outbox.enabled {
            self.outbox.enabled = enabled;
        }
        if let Some(batch_size) = partial.outbox.batch_size {
            self.outbox.batch_size = batch_size;
        }
        if let Some(poll_interval_ms) = partial.outbox.poll_interval_ms {
            self.outbox.poll_interval_ms = poll_interval_ms;
        }
        if let Some(claim_ttl_ms) = partial.outbox.claim_ttl_ms {
            self.outbox.claim_ttl_ms = claim_ttl_ms;
        }
        if let Some(base_retry_delay_ms) = partial.outbox.base_retry_delay_ms {
            self.outbox.base_retry_delay_ms = base_retry_delay_ms;
        }
        if let Some(max_retry_delay_ms) = partial.outbox.max_retry_delay_ms {
            self.outbox.max_retry_delay_ms = max_retry_delay_ms;
        }
        if let Some(concurrency) = partial.batch.concurrency {
            self.batch.concurrency = concurrency;
        }
        if let Some(concurrency) = partial.batch.batch_concurrency {
            self.batch.concurrency = concurrency;
        }
        if let Some(tick_interval_ms) = partial.batch.tick_interval_ms {
            self.batch.tick_interval_ms = tick_interval_ms;
        }
        if let Some(require_shard_readiness) = partial.readiness.require_shard_readiness {
            self.readiness.require_shard_readiness = require_shard_readiness;
        }
        self.startup.apply_partial(partial.startup);
        if let Some(url) = partial.redis.url {
            self.redis.url = Some(url);
        }
        if let Some(key_prefix) = partial.redis.key_prefix {
            self.redis.key_prefix = key_prefix;
        }
        if let Some(consumer_group) = partial.redis.consumer_group {
            self.redis.consumer_group = consumer_group;
        }
        if let Some(visibility_timeout_ms) = partial.redis.visibility_timeout_ms {
            self.redis.visibility_timeout_ms = visibility_timeout_ms;
        }
        if let Some(poll_interval_ms) = partial.redis.poll_interval_ms {
            self.redis.poll_interval_ms = poll_interval_ms;
        }
        if let Some(reconcile_interval_ms) = partial.redis.reconcile_interval_ms {
            self.redis.reconcile_interval_ms = reconcile_interval_ms;
        }
        if let Some(reconcile_batch) = partial.redis.reconcile_batch {
            self.redis.reconcile_batch = reconcile_batch;
        }
        if let Some(run_on) = partial.retention.run_on {
            self.retention.run_on = run_on;
        }
        if let Some(key_exchange) = partial.tls.key_exchange {
            self.tls.key_exchange = key_exchange;
        }
        self.worker.apply_partial(partial.worker);
    }

    fn apply_env_overrides(&mut self, env: &dyn Env) -> Result<(), ConfigError> {
        if let Ok(mode) = env.var("AUTUMN_HARVEST__MODE") {
            self.mode = parse_mode(&mode)?;
        }

        if let Ok(worker_enabled) = env.var("AUTUMN_HARVEST__WORKER_ENABLED") {
            self.worker_enabled = Some(parse_bool(
                "AUTUMN_HARVEST__WORKER_ENABLED",
                &worker_enabled,
            )?);
        }

        if let Ok(scheduler_enabled) = env.var("AUTUMN_HARVEST__SCHEDULER_ENABLED") {
            self.scheduler_enabled = Some(parse_bool(
                "AUTUMN_HARVEST__SCHEDULER_ENABLED",
                &scheduler_enabled,
            )?);
        }

        if let Ok(url) = env.var("AUTUMN_HARVEST_DATABASE__URL") {
            self.database.url = (!url.is_empty()).then_some(url);
        }

        if let Ok(enabled) = env.var("AUTUMN_HARVEST_OUTBOX__ENABLED") {
            self.outbox.enabled = parse_bool("AUTUMN_HARVEST_OUTBOX__ENABLED", &enabled)?;
        }
        if let Ok(batch_size) = env.var("AUTUMN_HARVEST_OUTBOX__BATCH_SIZE") {
            self.outbox.batch_size = parse_i64("AUTUMN_HARVEST_OUTBOX__BATCH_SIZE", &batch_size)?;
        }
        if let Ok(poll_interval_ms) = env.var("AUTUMN_HARVEST_OUTBOX__POLL_INTERVAL_MS") {
            self.outbox.poll_interval_ms =
                parse_u64("AUTUMN_HARVEST_OUTBOX__POLL_INTERVAL_MS", &poll_interval_ms)?;
        }
        if let Ok(claim_ttl_ms) = env.var("AUTUMN_HARVEST_OUTBOX__CLAIM_TTL_MS") {
            self.outbox.claim_ttl_ms =
                parse_u64("AUTUMN_HARVEST_OUTBOX__CLAIM_TTL_MS", &claim_ttl_ms)?;
        }
        if let Ok(base_retry_delay_ms) = env.var("AUTUMN_HARVEST_OUTBOX__BASE_RETRY_DELAY_MS") {
            self.outbox.base_retry_delay_ms = parse_u64(
                "AUTUMN_HARVEST_OUTBOX__BASE_RETRY_DELAY_MS",
                &base_retry_delay_ms,
            )?;
        }
        if let Ok(max_retry_delay_ms) = env.var("AUTUMN_HARVEST_OUTBOX__MAX_RETRY_DELAY_MS") {
            self.outbox.max_retry_delay_ms = parse_u64(
                "AUTUMN_HARVEST_OUTBOX__MAX_RETRY_DELAY_MS",
                &max_retry_delay_ms,
            )?;
        }

        // Issue #102 calls the knob `batch_concurrency`; we accept either
        // spelling so operators can use whichever matches their habits and
        // the AC name resolves verbatim.
        if let Ok(concurrency) = env.var("AUTUMN_HARVEST_BATCH__CONCURRENCY") {
            self.batch.concurrency = parse_u32("AUTUMN_HARVEST_BATCH__CONCURRENCY", &concurrency)?;
        }
        if let Ok(concurrency) = env.var("AUTUMN_HARVEST_BATCH__BATCH_CONCURRENCY") {
            self.batch.concurrency =
                parse_u32("AUTUMN_HARVEST_BATCH__BATCH_CONCURRENCY", &concurrency)?;
        }
        if let Ok(tick_interval_ms) = env.var("AUTUMN_HARVEST_BATCH__TICK_INTERVAL_MS") {
            self.batch.tick_interval_ms =
                parse_u64("AUTUMN_HARVEST_BATCH__TICK_INTERVAL_MS", &tick_interval_ms)?;
        }
        if let Ok(require_shard_readiness) =
            env.var("AUTUMN_HARVEST_READINESS__REQUIRE_SHARD_READINESS")
        {
            self.readiness.require_shard_readiness = parse_bool(
                "AUTUMN_HARVEST_READINESS__REQUIRE_SHARD_READINESS",
                &require_shard_readiness,
            )?;
        }
        self.startup.apply_env_overrides(env)?;

        // Issue #1312. An empty `AUTUMN_HARVEST_REDIS__URL` means "off", the
        // same convention `AUTUMN_HARVEST_DATABASE__URL` uses above.
        if let Ok(url) = env.var("AUTUMN_HARVEST_REDIS__URL") {
            self.redis.url = (!url.is_empty()).then_some(url);
        }
        if let Ok(key_prefix) = env.var("AUTUMN_HARVEST_REDIS__KEY_PREFIX") {
            self.redis.key_prefix = key_prefix;
        }
        if let Ok(consumer_group) = env.var("AUTUMN_HARVEST_REDIS__CONSUMER_GROUP") {
            self.redis.consumer_group = consumer_group;
        }
        if let Ok(visibility_timeout_ms) = env.var("AUTUMN_HARVEST_REDIS__VISIBILITY_TIMEOUT_MS") {
            self.redis.visibility_timeout_ms = parse_u64(
                "AUTUMN_HARVEST_REDIS__VISIBILITY_TIMEOUT_MS",
                &visibility_timeout_ms,
            )?;
        }
        if let Ok(poll_interval_ms) = env.var("AUTUMN_HARVEST_REDIS__POLL_INTERVAL_MS") {
            self.redis.poll_interval_ms =
                parse_u64("AUTUMN_HARVEST_REDIS__POLL_INTERVAL_MS", &poll_interval_ms)?;
        }
        if let Ok(reconcile_interval_ms) = env.var("AUTUMN_HARVEST_REDIS__RECONCILE_INTERVAL_MS") {
            self.redis.reconcile_interval_ms = parse_u64(
                "AUTUMN_HARVEST_REDIS__RECONCILE_INTERVAL_MS",
                &reconcile_interval_ms,
            )?;
        }
        if let Ok(reconcile_batch) = env.var("AUTUMN_HARVEST_REDIS__RECONCILE_BATCH") {
            self.redis.reconcile_batch =
                parse_usize("AUTUMN_HARVEST_REDIS__RECONCILE_BATCH", &reconcile_batch)?;
        }
        if let Ok(run_on) = env.var("AUTUMN_HARVEST_RETENTION__RUN_ON") {
            self.retention.run_on =
                parse_retention_run_on("AUTUMN_HARVEST_RETENTION__RUN_ON", &run_on)?;
        }
        self.tls.apply_env_overrides(env)?;
        self.worker.apply_env_overrides(env)?;

        Ok(())
    }

    fn validate(&self) -> Result<(), ConfigError> {
        let database_config = DatabaseConfig {
            url: self.database.url.clone(),
            ..DatabaseConfig::default()
        };
        database_config.validate()?;

        if matches!(self.mode, HarvestMode::Split | HarvestMode::External)
            && self.database.url.is_none()
        {
            return Err(ConfigError::Validation(format!(
                "harvest.database.url is required when harvest.mode is {:?}",
                self.mode
            )));
        }

        if self.outbox.batch_size < 1 {
            return Err(ConfigError::Validation(
                "harvest.outbox.batch_size must be at least 1".to_owned(),
            ));
        }
        if self.outbox.poll_interval_ms < 1 {
            return Err(ConfigError::Validation(
                "harvest.outbox.poll_interval_ms must be at least 1".to_owned(),
            ));
        }
        if self.outbox.claim_ttl_ms < 1 {
            return Err(ConfigError::Validation(
                "harvest.outbox.claim_ttl_ms must be at least 1".to_owned(),
            ));
        }
        if self.outbox.base_retry_delay_ms < 1 {
            return Err(ConfigError::Validation(
                "harvest.outbox.base_retry_delay_ms must be at least 1".to_owned(),
            ));
        }
        if self.outbox.max_retry_delay_ms < self.outbox.base_retry_delay_ms {
            return Err(ConfigError::Validation(
                "harvest.outbox.max_retry_delay_ms must be greater than or equal to harvest.outbox.base_retry_delay_ms".to_owned(),
            ));
        }

        if self.batch.concurrency < 1 {
            return Err(ConfigError::Validation(
                "harvest.batch.concurrency must be at least 1".to_owned(),
            ));
        }
        if self.batch.tick_interval_ms < 1 {
            return Err(ConfigError::Validation(
                "harvest.batch.tick_interval_ms must be at least 1".to_owned(),
            ));
        }

        self.validate_redis()?;
        self.worker.validate()?;

        Ok(())
    }

    /// Validate the `[harvest.redis]` section (issue #1312).
    ///
    /// A build without the `redis` cargo feature carries no channel
    /// implementation. A configured URL there is rejected, so an operator
    /// never runs a binary that silently ignores the setting.
    ///
    /// The bounds below are the ones a wrong value breaks silently. Every key
    /// the channel owns carries `key_prefix`, so an empty prefix collides with
    /// unrelated keys in a shared Redis. Redis rejects an empty consumer group
    /// name at the first read, which is late. A poll interval above
    /// [`REDIS_POLL_INTERVAL_CEILING_MS`] holds one blocking read open for
    /// longer than the shutdown check tolerates. A visibility timeout below
    /// [`REDIS_VISIBILITY_TIMEOUT_FLOOR_MS`] lets a peer recover a reference
    /// the owning worker is still claiming.
    fn validate_redis(&self) -> Result<(), ConfigError> {
        if self.redis.key_prefix.is_empty() {
            return Err(ConfigError::Validation(
                "harvest.redis.key_prefix must not be empty".to_owned(),
            ));
        }
        if self.redis.consumer_group.is_empty() {
            return Err(ConfigError::Validation(
                "harvest.redis.consumer_group must not be empty".to_owned(),
            ));
        }
        if self.redis.visibility_timeout_ms < REDIS_VISIBILITY_TIMEOUT_FLOOR_MS {
            return Err(ConfigError::Validation(format!(
                "harvest.redis.visibility_timeout_ms must be at least \
                 {REDIS_VISIBILITY_TIMEOUT_FLOOR_MS}"
            )));
        }
        if self.redis.poll_interval_ms < 1 {
            return Err(ConfigError::Validation(
                "harvest.redis.poll_interval_ms must be at least 1".to_owned(),
            ));
        }
        if self.redis.poll_interval_ms > REDIS_POLL_INTERVAL_CEILING_MS {
            return Err(ConfigError::Validation(format!(
                "harvest.redis.poll_interval_ms must be at most {REDIS_POLL_INTERVAL_CEILING_MS}"
            )));
        }
        if self.redis.reconcile_interval_ms < 1 {
            return Err(ConfigError::Validation(
                "harvest.redis.reconcile_interval_ms must be at least 1".to_owned(),
            ));
        }
        if self.redis.reconcile_batch < 1 {
            return Err(ConfigError::Validation(
                "harvest.redis.reconcile_batch must be at least 1".to_owned(),
            ));
        }

        if self.redis.url.is_some() && !cfg!(feature = "redis") {
            return Err(ConfigError::Validation(
                "harvest.redis.url is set but this binary is built without the `redis` cargo \
                 feature of autumn-harvest-plugin; rebuild with `--features redis` or unset \
                 harvest.redis.url"
                    .to_owned(),
            ));
        }

        Ok(())
    }
}

/// Where a resolved `harvest.mode` value came from (issue #1291).
///
/// A refusal that only names the resolved mode leaves a developer guessing
/// where it came from. This says exactly that, so a refusal message can name
/// the variable or file to change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarvestModeSource {
    /// No override anywhere. The value is the built-in default, `embedded`.
    Default,
    /// The `AUTUMN_HARVEST__MODE` environment variable set it.
    Env,
    /// This config file set it, in its `[harvest]` table.
    ConfigFile(PathBuf),
}

impl std::fmt::Display for HarvestModeSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Default => write!(f, "the built-in default"),
            Self::Env => write!(f, "the AUTUMN_HARVEST__MODE environment variable"),
            Self::ConfigFile(path) => write!(f, "{}", path.display()),
        }
    }
}

/// Resolve `harvest.mode` and say where the value came from.
///
/// A narrow twin of [`HarvestRuntimeConfig::load_with_env`]. It reads the
/// same config files under the same precedence — root file, then
/// profile-specific file, then environment — but tracks one field only.
/// A caller that must name the responsible variable or file reads the
/// source here. The dev runtime's startup gate does this (issue #1291). A
/// fully loaded [`HarvestRuntimeConfig`] drops that provenance.
///
/// # Errors
///
/// Returns [`ConfigError`] when a config file cannot be read or parsed, or
/// when `AUTUMN_HARVEST__MODE` names an unrecognised mode.
pub fn resolve_harvest_mode_source(
    env: &dyn Env,
) -> Result<(HarvestMode, HarvestModeSource), ConfigError> {
    let profile = resolve_profile(env);
    let mut mode = HarvestMode::default();
    let mut source = HarvestModeSource::Default;

    let root_path = find_config_file_named("autumn.toml", env);
    if let Some(root) = load_partial_root(&root_path)?
        && let Some(configured) = root.harvest.mode
    {
        mode = configured;
        source = HarvestModeSource::ConfigFile(root_path);
    }

    if let Some(profile) = &profile {
        let profile_path = find_config_file_named(&format!("autumn-{profile}.toml"), env);
        if let Some(root) = load_partial_root(&profile_path)?
            && let Some(configured) = root.harvest.mode
        {
            mode = configured;
            source = HarvestModeSource::ConfigFile(profile_path);
        }
    }

    if let Ok(raw) = env.var("AUTUMN_HARVEST__MODE") {
        mode = parse_mode(&raw)?;
        source = HarvestModeSource::Env;
    }

    Ok((mode, source))
}

impl Default for HarvestRuntimeConfig {
    fn default() -> Self {
        Self {
            mode: HarvestMode::Embedded,
            worker_enabled: None,
            scheduler_enabled: None,
            database: HarvestDatabaseConfig::default(),
            outbox: HarvestOutboxConfig::default(),
            batch: HarvestBatchConfig::default(),
            readiness: HarvestReadinessConfig::default(),
            startup: HarvestStartupConfig::default(),
            redis: HarvestRedisConfig::default(),
            retention: HarvestRetentionConfig::default(),
            worker: HarvestWorkerConfig::default(),
            tls: HarvestTlsConfig::default(),
        }
    }
}

impl HarvestRedisConfig {
    /// The configured URL with any userinfo removed.
    ///
    /// A Redis URL can carry a user name and a password. Startup logs and
    /// error messages name the endpoint, so they use this form. Returns
    /// `None` when Redis dispatch is off.
    #[must_use]
    pub fn redacted_url(&self) -> Option<String> {
        self.url.as_deref().map(redact_userinfo)
    }
}

impl Default for HarvestRedisConfig {
    fn default() -> Self {
        Self {
            url: None,
            key_prefix: "harvest".to_owned(),
            consumer_group: "harvest_workers".to_owned(),
            visibility_timeout_ms: 60_000,
            poll_interval_ms: 20,
            reconcile_interval_ms: 1_000,
            reconcile_batch: DEFAULT_DISPATCH_RECONCILE_BATCH,
        }
    }
}

impl Default for HarvestOutboxConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            batch_size: 32,
            poll_interval_ms: 1_000,
            claim_ttl_ms: 30_000,
            base_retry_delay_ms: 1_000,
            max_retry_delay_ms: 60_000,
        }
    }
}

impl Default for HarvestBatchConfig {
    fn default() -> Self {
        Self {
            // Matches the issue's default: cap fan-out at 32 in-flight ops.
            concurrency: 32,
            tick_interval_ms: 500,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct PartialRoot {
    #[serde(default)]
    harvest: PartialHarvestRuntimeConfig,
}

#[derive(Debug, Default, Deserialize)]
struct PartialHarvestRuntimeConfig {
    mode: Option<HarvestMode>,
    worker_enabled: Option<bool>,
    scheduler_enabled: Option<bool>,
    #[serde(default)]
    database: PartialHarvestDatabaseConfig,
    #[serde(default)]
    outbox: PartialHarvestOutboxConfig,
    #[serde(default)]
    batch: PartialHarvestBatchConfig,
    #[serde(default)]
    readiness: PartialHarvestReadinessConfig,
    #[serde(default)]
    startup: PartialHarvestStartupConfig,
    #[serde(default)]
    redis: PartialHarvestRedisConfig,
    #[serde(default)]
    sqlite: PartialHarvestSqliteConfig,
    #[serde(default)]
    retention: PartialHarvestRetentionConfig,
    #[serde(default)]
    worker: PartialHarvestWorkerConfig,
    #[serde(default)]
    tls: PartialHarvestTlsConfig,
}

/// `[harvest.tls]` is a new section, so it refuses an unknown key. A typo
/// must stop the boot. It must not leave the policy at its default in
/// silence.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct PartialHarvestTlsConfig {
    #[serde(default, deserialize_with = "deserialize_key_exchange")]
    key_exchange: Option<autumn_harvest::pq_tls::KxPolicy>,
}

/// Read `key_exchange` from TOML. An unknown value is an error.
fn deserialize_key_exchange<'de, D>(
    deserializer: D,
) -> Result<Option<autumn_harvest::pq_tls::KxPolicy>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    value.parse().map(Some).map_err(serde::de::Error::custom)
}

/// `[harvest.worker]` is a new section, so it refuses an unknown key. A typo
/// such as `queue = [...]` must stop the boot. It must not leave the worker
/// unnarrowed in silence.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct PartialHarvestWorkerConfig {
    queues: Option<Vec<String>>,
}

#[derive(Debug, Default, Deserialize)]
struct PartialHarvestRetentionConfig {
    run_on: Option<RetentionRunOn>,
}

#[derive(Debug, Default, Deserialize)]
struct PartialHarvestSqliteConfig {
    path: Option<String>,
    tick_ms: Option<u64>,
    #[serde(default)]
    slots: Option<PartialHarvestSqliteSlotsConfig>,
    ship_before_ack: Option<bool>,
    shared_control: Option<bool>,
}

/// `[harvest.sqlite.slots]` is a new section, so it refuses an unknown key.
/// A typo must stop the boot. It must not leave the deployment on one file.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct PartialHarvestSqliteSlotsConfig {
    shard_count: Option<u32>,
    root: Option<String>,
    max_open: Option<usize>,
    idle_close_secs: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
struct PartialHarvestDatabaseConfig {
    url: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct PartialHarvestOutboxConfig {
    enabled: Option<bool>,
    batch_size: Option<i64>,
    poll_interval_ms: Option<u64>,
    claim_ttl_ms: Option<u64>,
    base_retry_delay_ms: Option<u64>,
    max_retry_delay_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
struct PartialHarvestBatchConfig {
    concurrency: Option<u32>,
    /// Issue #102 spells the field `batch_concurrency`. Either key sets the
    /// same field; if both are present, `batch_concurrency` wins because it
    /// is the issue's canonical name.
    batch_concurrency: Option<u32>,
    tick_interval_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
struct PartialHarvestReadinessConfig {
    require_shard_readiness: Option<bool>,
}

#[derive(Debug, Default, Clone, Copy, Deserialize)]
struct PartialHarvestStartupConfig {
    orphaned_workflows: Option<OrphanStartupAction>,
}

#[derive(Debug, Default, Deserialize)]
struct PartialHarvestRedisConfig {
    url: Option<String>,
    key_prefix: Option<String>,
    consumer_group: Option<String>,
    visibility_timeout_ms: Option<u64>,
    poll_interval_ms: Option<u64>,
    reconcile_interval_ms: Option<u64>,
    reconcile_batch: Option<usize>,
}

fn find_config_file_named(filename: &str, env: &dyn Env) -> PathBuf {
    if let Ok(manifest_dir) = env.var("AUTUMN_MANIFEST_DIR") {
        let candidate = PathBuf::from(manifest_dir).join(filename);
        if candidate.exists() {
            return candidate;
        }
    }
    PathBuf::from(filename)
}

fn load_partial_root(path: &Path) -> Result<Option<PartialRoot>, ConfigError> {
    match std::fs::read_to_string(path) {
        Ok(contents) => Ok(Some(toml::from_str(&contents)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(ConfigError::Io(error)),
    }
}

/// The operator config files, in precedence order: `autumn.toml`, then
/// `autumn-{profile}.toml`. A file that does not exist is skipped.
/// The default drive tick of the SQLite backend, in milliseconds.
pub const DEFAULT_SQLITE_TICK_MS: u64 = 250;

/// The longest accepted `harvest.sqlite.tick_ms`.
///
/// The tick is the wait after a failed drive pass. It is also the interval of
/// the tenant wake sweep, so a longer tick delays the wake of a closed tenant.
const SQLITE_TICK_CEILING_MS: u64 = 60_000;

/// The `[harvest.sqlite]` section (issue #2467).
///
/// Only a build with the `sqlite` feature reads it. A build without the
/// feature refuses a file that sets it, so the setting is never ignored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarvestSqliteConfig {
    /// The Harvest database file. `None` derives it from the app database:
    /// `app.db` gives `app.harvest.db` in the same directory.
    pub path: Option<String>,
    /// How long a failed drive pass waits before the next pass, in
    /// milliseconds. The tenant wake sweep runs on the same interval. An idle
    /// driver wakes at its next deadline instead (ADR 0021). A command drives
    /// at once.
    pub tick_ms: u64,
    /// `[harvest.sqlite.slots]`: slot mode, one Harvest file for each slot
    /// of a named fleet.
    pub slots: HarvestSqliteSlotsConfig,
    /// Hold the answer of each write to a tenant or slot Harvest file until
    /// the replica holds its WAL frames. A takeover across hosts then loses
    /// no acknowledged write. Each write waits for one upload. Off by
    /// default: a takeover can then lose up to `rpo_secs` of writes.
    pub ship_before_ack: bool,
    /// Share one control Harvest file between the hosts of a slot fleet.
    /// The host of the control slot drives it, and it ships to the replica.
    /// A new owner of that slot restores it and drives it. Off by default:
    /// each host then drives the control file of its own volume.
    pub shared_control: bool,
}

impl Default for HarvestSqliteConfig {
    fn default() -> Self {
        Self {
            path: None,
            tick_ms: DEFAULT_SQLITE_TICK_MS,
            slots: HarvestSqliteSlotsConfig::default(),
            ship_before_ack: false,
            shared_control: false,
        }
    }
}

/// The default `harvest.sqlite.slots.max_open`.
pub const DEFAULT_SLOTS_MAX_OPEN: usize = 64;

/// The default `harvest.sqlite.slots.idle_close_secs`.
pub const DEFAULT_SLOTS_IDLE_CLOSE_SECS: u64 = 300;

/// The `[harvest.sqlite.slots]` section.
///
/// A shard count turns slot mode on. `HarvestPlugin::sqlite_slots` sets the
/// same count in code, and this section wins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarvestSqliteSlotsConfig {
    /// The slot count, a power of two from 1 to 16384. `None` leaves the
    /// count to the code.
    pub shard_count: Option<u32>,
    /// The root directory of the slot fleet. `None` puts it beside the
    /// control Harvest file: `app.harvest.db` gives `app.harvest-slots`.
    pub root: Option<String>,
    /// The most slot files open at one time.
    pub max_open: usize,
    /// How long an unused slot file stays open. Zero keeps it open.
    pub idle_close_secs: u64,
}

impl Default for HarvestSqliteSlotsConfig {
    fn default() -> Self {
        Self {
            shard_count: None,
            root: None,
            max_open: DEFAULT_SLOTS_MAX_OPEN,
            idle_close_secs: DEFAULT_SLOTS_IDLE_CLOSE_SECS,
        }
    }
}

impl HarvestSqliteConfig {
    /// Load `[harvest.sqlite]` from the Autumn config files and the process
    /// environment.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when a config file cannot be read or parsed,
    /// or when a value is invalid.
    pub fn load() -> Result<Self, ConfigError> {
        Self::load_with_env(&OsEnv)
    }

    /// Load `[harvest.sqlite]` with an explicit environment provider.
    ///
    /// The sources are `autumn.toml`, then `autumn-{profile}.toml`, then
    /// `AUTUMN_HARVEST_SQLITE__PATH`, `AUTUMN_HARVEST_SQLITE__TICK_MS`,
    /// `AUTUMN_HARVEST_SQLITE__SHIP_BEFORE_ACK` and
    /// `AUTUMN_HARVEST_SQLITE__SHARED_CONTROL`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when a config file cannot be read or parsed,
    /// or when a value is invalid.
    pub fn load_with_env(env: &dyn Env) -> Result<Self, ConfigError> {
        let mut config = Self::default();
        for root in load_operator_roots(env)? {
            let partial = root.harvest.sqlite;
            if let Some(path) = partial.path {
                config.path = Some(path);
            }
            if let Some(tick_ms) = partial.tick_ms {
                config.tick_ms = tick_ms;
            }
            if let Some(slots) = partial.slots {
                config.slots.merge(slots);
            }
            if let Some(on) = partial.ship_before_ack {
                config.ship_before_ack = on;
            }
            if let Some(on) = partial.shared_control {
                config.shared_control = on;
            }
        }
        if let Ok(path) = env.var("AUTUMN_HARVEST_SQLITE__PATH") {
            config.path = (!path.is_empty()).then_some(path);
        }
        if let Ok(tick_ms) = env.var("AUTUMN_HARVEST_SQLITE__TICK_MS") {
            config.tick_ms = parse_u64("AUTUMN_HARVEST_SQLITE__TICK_MS", &tick_ms)?;
        }
        if let Ok(on) = env.var("AUTUMN_HARVEST_SQLITE__SHIP_BEFORE_ACK") {
            config.ship_before_ack = parse_bool("AUTUMN_HARVEST_SQLITE__SHIP_BEFORE_ACK", &on)?;
        }
        if let Ok(on) = env.var("AUTUMN_HARVEST_SQLITE__SHARED_CONTROL") {
            config.shared_control = parse_bool("AUTUMN_HARVEST_SQLITE__SHARED_CONTROL", &on)?;
        }
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if self.tick_ms < 1 || self.tick_ms > SQLITE_TICK_CEILING_MS {
            return Err(ConfigError::Validation(format!(
                "harvest.sqlite.tick_ms must be between 1 and {SQLITE_TICK_CEILING_MS}"
            )));
        }
        if self
            .path
            .as_deref()
            .is_some_and(|path| path.trim().is_empty())
        {
            return Err(ConfigError::Validation(
                "harvest.sqlite.path must not be blank".to_owned(),
            ));
        }
        self.slots.validate()
    }
}

impl HarvestSqliteSlotsConfig {
    fn merge(&mut self, partial: PartialHarvestSqliteSlotsConfig) {
        if let Some(count) = partial.shard_count {
            self.shard_count = Some(count);
        }
        if let Some(root) = partial.root {
            self.root = Some(root);
        }
        if let Some(max_open) = partial.max_open {
            self.max_open = max_open;
        }
        if let Some(secs) = partial.idle_close_secs {
            self.idle_close_secs = secs;
        }
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if let Some(count) = self.shard_count {
            autumn_harvest::shard_rules::fleet_slot_shards(count).map_err(|error| {
                ConfigError::Validation(format!("harvest.sqlite.slots.{error}"))
            })?;
        }
        if self
            .root
            .as_deref()
            .is_some_and(|root| root.trim().is_empty())
        {
            return Err(ConfigError::Validation(
                "harvest.sqlite.slots.root must not be blank".to_owned(),
            ));
        }
        if self.max_open == 0 {
            return Err(ConfigError::Validation(
                "harvest.sqlite.slots.max_open must be at least 1".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Refuse `[harvest.sqlite]` in a build without the `sqlite` feature.
///
/// That build has no SQLite backend. A set path there would be ignored, and
/// Harvest would write to Postgres instead.
fn reject_sqlite_section_without_feature(
    section: &PartialHarvestSqliteConfig,
) -> Result<(), ConfigError> {
    if cfg!(feature = "sqlite")
        || (section.path.is_none() && section.tick_ms.is_none() && section.slots.is_none())
    {
        return Ok(());
    }
    Err(ConfigError::Validation(
        "[harvest.sqlite] is set, but this build of autumn-harvest-plugin has no `sqlite` \
         feature. Enable `autumn-harvest-plugin/sqlite` in an app built on `autumn-web/sqlite`, \
         or remove the section"
            .to_owned(),
    ))
}

/// The environment variables of `[harvest.sqlite]`.
const SQLITE_ENV_VARS: [&str; 2] = [
    "AUTUMN_HARVEST_SQLITE__PATH",
    "AUTUMN_HARVEST_SQLITE__TICK_MS",
];

/// Refuse a `[harvest.sqlite]` environment variable in a build without the
/// `sqlite` feature, as [`reject_sqlite_section_without_feature`] refuses
/// the file section. An environment-only deployment would otherwise write
/// to Postgres with no error.
fn reject_sqlite_env_without_feature(env: &dyn Env) -> Result<(), ConfigError> {
    if cfg!(feature = "sqlite") {
        return Ok(());
    }
    let Some(name) = SQLITE_ENV_VARS
        .iter()
        .find(|name| env.var(name).is_ok_and(|value| !value.is_empty()))
    else {
        return Ok(());
    };
    Err(ConfigError::Validation(format!(
        "{name} is set, but this build of autumn-harvest-plugin has no `sqlite` feature. \
         Enable `autumn-harvest-plugin/sqlite` in an app built on `autumn-web/sqlite`, or \
         unset it"
    )))
}

fn load_operator_roots(env: &dyn Env) -> Result<Vec<PartialRoot>, ConfigError> {
    let mut roots = Vec::new();
    for path in operator_config_paths(env) {
        if let Some(root) = load_partial_root(&path)? {
            roots.push(root);
        }
    }
    Ok(roots)
}

/// The operator config file paths, in precedence order.
fn operator_config_paths(env: &dyn Env) -> Vec<PathBuf> {
    let mut paths = vec![find_config_file_named("autumn.toml", env)];
    if let Some(profile) = resolve_profile(env) {
        paths.push(find_config_file_named(
            &format!("autumn-{profile}.toml"),
            env,
        ));
    }
    paths
}

/// Only the `[harvest.startup]` table of a config file.
#[derive(Debug, Default, Deserialize)]
struct StartupOnlyRoot {
    #[serde(default)]
    harvest: StartupOnlyHarvest,
}

#[derive(Debug, Default, Deserialize)]
struct StartupOnlyHarvest {
    #[serde(default)]
    startup: PartialHarvestStartupConfig,
}

/// Only the `[harvest.worker]` table of a config file.
#[derive(Debug, Default, Deserialize)]
struct WorkerOnlyRoot {
    #[serde(default)]
    harvest: WorkerOnlyHarvest,
}

#[derive(Debug, Default, Deserialize)]
struct WorkerOnlyHarvest {
    #[serde(default)]
    worker: PartialHarvestWorkerConfig,
}

/// Only the `[harvest.tls]` table of a config file.
#[derive(Debug, Default, Deserialize)]
struct TlsOnlyRoot {
    #[serde(default)]
    harvest: TlsOnlyHarvest,
}

#[derive(Debug, Default, Deserialize)]
struct TlsOnlyHarvest {
    #[serde(default)]
    tls: PartialHarvestTlsConfig,
}

/// Read `[harvest.tls]` from `path`. A missing file gives `None`.
fn load_tls_section(path: &Path) -> Result<Option<PartialHarvestTlsConfig>, ConfigError> {
    Ok(load_section::<TlsOnlyRoot>(path, "tls")?.map(|root| root.harvest.tls))
}

/// Read `[harvest.startup]` from `path`. A missing file gives `None`.
fn load_startup_section(path: &Path) -> Result<Option<PartialHarvestStartupConfig>, ConfigError> {
    Ok(load_section::<StartupOnlyRoot>(path, "startup")?.map(|root| root.harvest.startup))
}

/// Read `[harvest.worker]` from `path`. A missing file gives `None`.
fn load_worker_section(path: &Path) -> Result<Option<PartialHarvestWorkerConfig>, ConfigError> {
    Ok(load_section::<WorkerOnlyRoot>(path, "worker")?.map(|root| root.harvest.worker))
}

/// Read one `[harvest.<table>]` view of `path`. A missing file gives `None`.
///
/// The parse error names the file and the byte offset only. The TOML error
/// text quotes the failing line, which can hold a password.
fn load_section<R: serde::de::DeserializeOwned>(
    path: &Path,
    table: &str,
) -> Result<Option<R>, ConfigError> {
    let contents = match std::fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(ConfigError::Io(error)),
    };
    toml::from_str::<R>(&contents).map(Some).map_err(|error| {
        let offset = error
            .span()
            .map_or_else(String::new, |span| format!(" at byte {}", span.start));
        ConfigError::Validation(format!(
            "could not parse {}{offset}: the file is not valid TOML, or \
             [harvest.{table}] holds an invalid value",
            path.display()
        ))
    })
}

fn resolve_profile(env: &dyn Env) -> Option<String> {
    resolve_profile_input(env).and_then(|profile| normalize_profile_name(&profile))
}

/// The raw profile selector, in the autumn-web order (issue #1614).
///
/// The order is `AUTUMN_ENV`, `AUTUMN_PROFILE`, `--profile`, then
/// `AUTUMN_IS_DEBUG`. `HarvestEmbedding::with_ambient_profile` also reads
/// `AUTUMN_ENV` first. A different order here would read the wrong
/// `autumn-{profile}.toml`, and a `fail` orphan setting in it would be lost.
fn resolve_profile_input(env: &dyn Env) -> Option<String> {
    for key in ["AUTUMN_ENV", "AUTUMN_PROFILE"] {
        if let Ok(profile) = env.var(key)
            && !profile.trim().is_empty()
        {
            return Some(profile);
        }
    }

    let args: Vec<String> = std::env::args().collect();
    for (i, arg) in args.iter().enumerate() {
        if arg == "--profile"
            && let Some(profile) = args.get(i + 1)
        {
            return Some(profile.clone());
        }
        if let Some(profile) = arg.strip_prefix("--profile=") {
            return Some(profile.to_owned());
        }
    }

    match env.var("AUTUMN_IS_DEBUG").ok().as_deref() {
        Some("1") => Some("dev".to_owned()),
        Some("0") => Some("prod".to_owned()),
        _ => None,
    }
}

fn parse_mode(value: &str) -> Result<HarvestMode, ConfigError> {
    match value {
        "embedded" => Ok(HarvestMode::Embedded),
        "split" => Ok(HarvestMode::Split),
        "external" => Ok(HarvestMode::External),
        _ => Err(ConfigError::Validation(format!(
            "invalid harvest mode {value:?}; expected one of: embedded, split, external"
        ))),
    }
}

/// Parse an [`OrphanStartupAction`] from an environment override.
///
/// Case-insensitive (`off`/`warn`/`fail` in any casing). The error message
/// names the `orphaned_workflows` field so an operator can find it regardless
/// of the (uppercase) env-var key. TOML values are lowercase-only via
/// `#[serde(rename_all = "lowercase")]`, matching the `HarvestMode` precedent.
fn parse_orphan_startup_action(key: &str, value: &str) -> Result<OrphanStartupAction, ConfigError> {
    match value.to_ascii_lowercase().as_str() {
        "off" => Ok(OrphanStartupAction::Off),
        "warn" => Ok(OrphanStartupAction::Warn),
        "fail" => Ok(OrphanStartupAction::Fail),
        _ => Err(ConfigError::Validation(format!(
            "invalid orphaned_workflows value for {key}: {value:?}; expected one of: off, warn, fail"
        ))),
    }
}

/// Parse a [`RetentionRunOn`] from an environment override (issue #2478).
///
/// The match ignores case, as for `orphaned_workflows`. A TOML value must be
/// lowercase. An unknown value is an error, so a typo cannot turn retention
/// off.
fn parse_retention_run_on(key: &str, value: &str) -> Result<RetentionRunOn, ConfigError> {
    match value.to_ascii_lowercase().as_str() {
        "scheduler" => Ok(RetentionRunOn::Scheduler),
        "all" => Ok(RetentionRunOn::All),
        _ => Err(ConfigError::Validation(format!(
            "invalid retention run_on value for {key}: {value:?}; expected one of: scheduler, all"
        ))),
    }
}

/// Parse a TLS key exchange policy from an environment override (issue
/// #2866). An unknown value is an error, so a typo cannot weaken the policy.
fn parse_key_exchange(
    key: &str,
    value: &str,
) -> Result<autumn_harvest::pq_tls::KxPolicy, ConfigError> {
    value
        .parse()
        .map_err(|error| ConfigError::Validation(format!("invalid value for {key}: {error}")))
}

/// What redaction returns when the authority cannot be isolated.
///
/// A caller prints this instead of a URL that may still hold a password.
const REDACTED_URL: &str = "<redacted>";

/// Remove the `user:password@` part of a URL authority.
///
/// The scan is bounded to the authority: the first `/`, `?` or `#` after the
/// scheme ends it. An `@` later in the path or the query is left alone.
///
/// The function fails closed and returns [`REDACTED_URL`] when it cannot
/// isolate the authority (issue #1312). Two inputs reach that path. A string
/// with no `://` has no authority. The second input is an unencoded `/`
/// inside the password, as in `redis://user:pa/ss@host:6379`. That `/` moves
/// the `@` out of the authority. The scan then sees `user:pa`, which is not a
/// valid host and port. Returning the input unchanged in either case would
/// print the password.
fn redact_userinfo(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return REDACTED_URL.to_owned();
    };
    let authority_start = scheme_end + 3;
    let rest = &url[authority_start..];
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    if let Some(at) = rest[..authority_end].rfind('@') {
        return format!("{}{}", &url[..authority_start], &rest[at + 1..]);
    }
    if is_bare_host_and_port(&rest[..authority_end]) {
        return url.to_owned();
    }
    REDACTED_URL.to_owned()
}

/// True when `authority` reads as a host with an optional numeric port.
///
/// The check is what separates a credential-free URL from one whose password
/// hides the `@` behind an unencoded `/`. A bracketed IPv6 literal keeps its
/// brackets, so the port scan starts after the closing bracket.
fn is_bare_host_and_port(authority: &str) -> bool {
    let host_end = authority
        .rfind(']')
        .map_or(0, |bracket| bracket.saturating_add(1));
    let (host, port) = match authority[host_end..].split_once(':') {
        Some((head, port)) => (&authority[..host_end + head.len()], Some(port)),
        None => (authority, None),
    };
    if host.is_empty() {
        return false;
    }
    port.is_none_or(|port| !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit()))
}

fn parse_bool(key: &str, value: &str) -> Result<bool, ConfigError> {
    match value {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(ConfigError::Validation(format!(
            "invalid boolean for {key}: {value:?}"
        ))),
    }
}

fn parse_i64(key: &str, value: &str) -> Result<i64, ConfigError> {
    value
        .parse::<i64>()
        .map_err(|_| ConfigError::Validation(format!("invalid integer for {key}: {value:?}")))
}

fn parse_u64(key: &str, value: &str) -> Result<u64, ConfigError> {
    value
        .parse::<u64>()
        .map_err(|_| ConfigError::Validation(format!("invalid integer for {key}: {value:?}")))
}

fn parse_u32(key: &str, value: &str) -> Result<u32, ConfigError> {
    value
        .parse::<u32>()
        .map_err(|_| ConfigError::Validation(format!("invalid integer for {key}: {value:?}")))
}

fn parse_usize(key: &str, value: &str) -> Result<usize, ConfigError> {
    value
        .parse::<usize>()
        .map_err(|_| ConfigError::Validation(format!("invalid integer for {key}: {value:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::{Path, PathBuf};

    use autumn_web::config::MockEnv;

    #[test]
    fn harvest_config_defaults_to_embedded_mode() {
        let env = MockEnv::new();
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert_eq!(config.mode, HarvestMode::Embedded);
        // Unset means "follow the process role" (issue #2477).
        assert_eq!(config.worker_enabled, None);
        assert_eq!(config.scheduler_enabled, None);
        assert_eq!(config.database.url, None);
    }

    /// `AUTUMN_HARVEST__WORKER_ENABLED` stays the explicit override (issue
    /// #2477). Each env value and each TOML value is kept as explicit.
    #[test]
    fn an_env_or_toml_switch_is_kept_as_an_explicit_value() {
        for value in [true, false] {
            let env = MockEnv::new()
                .with("AUTUMN_HARVEST__WORKER_ENABLED", &value.to_string())
                .with("AUTUMN_HARVEST__SCHEDULER_ENABLED", &value.to_string());
            let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
            assert_eq!(config.worker_enabled, Some(value));
            assert_eq!(config.scheduler_enabled, Some(value));
        }

        let dir = unique_temp_dir("harvest-config-switch-true");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest]\nworker_enabled = true\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.worker_enabled, Some(true));
        assert_eq!(config.scheduler_enabled, None);

        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_HARVEST__WORKER_ENABLED", "false");
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.worker_enabled, Some(false), "the env beats the file");
    }

    /// The `prod` profile turns on `strict_config` (since autumn-web 0.9).
    /// The check refuses an undeclared `[harvest]` table and accepts a declared one.
    #[test]
    fn strict_prod_config_accepts_harvest_only_as_a_declared_root() {
        use autumn_web::config::AutumnConfig;
        use std::collections::BTreeSet;

        let dir = unique_temp_dir("harvest-config-strict-prod");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest]
mode = "embedded"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_PROFILE", "prod");

        let error = AutumnConfig::load_with_env(&env)
            .expect_err("strict_config must refuse an undeclared [harvest] table");
        assert!(
            error.to_string().contains(HARVEST_CONFIG_ROOT),
            "expected the refusal to name the harvest root, got {error}"
        );

        let roots = BTreeSet::from([HARVEST_CONFIG_ROOT.to_owned()]);
        AutumnConfig::load_with_env_and_plugin_roots(&env, &roots)
            .expect("strict_config must accept a declared [harvest] table");
    }

    #[test]
    fn harvest_config_split_mode_requires_database_url() {
        let dir = unique_temp_dir("harvest-config-split");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest]
mode = "split"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_PROFILE", "dev");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("split mode must fail without harvest database url");

        assert!(
            error.to_string().contains("harvest.database.url"),
            "expected missing harvest.database.url validation error, got {error}"
        );
    }

    #[test]
    fn harvest_config_external_mode_requires_database_url() {
        let dir = unique_temp_dir("harvest-config-external");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest]
mode = "external"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_PROFILE", "prod");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("external mode must fail without harvest database url");

        assert!(
            error.to_string().contains("harvest.database.url"),
            "expected missing harvest.database.url validation error, got {error}"
        );
    }

    #[test]
    fn harvest_config_allows_external_mode_with_runtime_toggles_disabled() {
        let dir = unique_temp_dir("harvest-config-toggles");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest]
mode = "external"
worker_enabled = false
scheduler_enabled = false

[harvest.database]
url = "postgres://harvest:harvest@localhost:5432/harvest"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_PROFILE", "prod");

        let config =
            HarvestRuntimeConfig::load_with_env(&env).expect("external config should load");

        assert_eq!(config.mode, HarvestMode::External);
        assert_eq!(config.worker_enabled, Some(false));
        assert_eq!(config.scheduler_enabled, Some(false));
        assert_eq!(
            config.database.url.as_deref(),
            Some("postgres://harvest:harvest@localhost:5432/harvest")
        );
    }

    #[test]
    fn harvest_config_env_overrides_toml() {
        let dir = unique_temp_dir("harvest-config-env");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest]
mode = "embedded"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_PROFILE", "dev")
            .with("AUTUMN_HARVEST__MODE", "external")
            .with("AUTUMN_HARVEST__WORKER_ENABLED", "false")
            .with("AUTUMN_HARVEST__SCHEDULER_ENABLED", "false")
            .with(
                "AUTUMN_HARVEST_DATABASE__URL",
                "postgres://harvest:harvest@localhost:5432/env_override",
            );

        let config =
            HarvestRuntimeConfig::load_with_env(&env).expect("env override config should load");

        assert_eq!(config.mode, HarvestMode::External);
        assert_eq!(config.worker_enabled, Some(false));
        assert_eq!(config.scheduler_enabled, Some(false));
        assert_eq!(
            config.database.url.as_deref(),
            Some("postgres://harvest:harvest@localhost:5432/env_override")
        );
    }

    #[test]
    fn harvest_config_outbox_defaults_are_sane() {
        let env = MockEnv::new();
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert!(config.outbox.enabled);
        assert_eq!(config.outbox.batch_size, 32);
        assert_eq!(config.outbox.poll_interval_ms, 1_000);
        assert_eq!(config.outbox.claim_ttl_ms, 30_000);
        assert_eq!(config.outbox.base_retry_delay_ms, 1_000);
        assert_eq!(config.outbox.max_retry_delay_ms, 60_000);
    }

    #[test]
    fn harvest_config_outbox_env_overrides_are_applied() {
        let env = MockEnv::new()
            .with("AUTUMN_HARVEST_OUTBOX__ENABLED", "false")
            .with("AUTUMN_HARVEST_OUTBOX__BATCH_SIZE", "64")
            .with("AUTUMN_HARVEST_OUTBOX__POLL_INTERVAL_MS", "250")
            .with("AUTUMN_HARVEST_OUTBOX__CLAIM_TTL_MS", "120000")
            .with("AUTUMN_HARVEST_OUTBOX__BASE_RETRY_DELAY_MS", "500")
            .with("AUTUMN_HARVEST_OUTBOX__MAX_RETRY_DELAY_MS", "900000");

        let config =
            HarvestRuntimeConfig::load_with_env(&env).expect("env overrides should parse cleanly");

        assert!(!config.outbox.enabled);
        assert_eq!(config.outbox.batch_size, 64);
        assert_eq!(config.outbox.poll_interval_ms, 250);
        assert_eq!(config.outbox.claim_ttl_ms, 120_000);
        assert_eq!(config.outbox.base_retry_delay_ms, 500);
        assert_eq!(config.outbox.max_retry_delay_ms, 900_000);
    }

    #[test]
    fn harvest_config_outbox_rejects_invalid_values() {
        let env = MockEnv::new()
            .with("AUTUMN_HARVEST_OUTBOX__BATCH_SIZE", "0")
            .with("AUTUMN_HARVEST_OUTBOX__POLL_INTERVAL_MS", "0");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("invalid outbox settings must fail validation");

        assert!(
            error.to_string().contains("outbox"),
            "expected outbox validation error, got {error}"
        );
    }

    #[test]
    fn harvest_config_readiness_defaults_do_not_gate_health() {
        let env = MockEnv::new();
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert!(!config.readiness.require_shard_readiness);
    }

    #[test]
    fn harvest_config_readiness_toml_can_gate_health() {
        let dir = unique_temp_dir("harvest-config-readiness-toml");
        write_file(
            &dir.join("autumn.toml"),
            r"
[harvest.readiness]
require_shard_readiness = true
",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());

        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert!(config.readiness.require_shard_readiness);
    }

    #[test]
    fn harvest_config_readiness_env_overrides_toml() {
        let dir = unique_temp_dir("harvest-config-readiness-env");
        write_file(
            &dir.join("autumn.toml"),
            r"
[harvest.readiness]
require_shard_readiness = false
",
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_HARVEST_READINESS__REQUIRE_SHARD_READINESS", "true");

        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert!(config.readiness.require_shard_readiness);
    }

    #[test]
    fn startup_orphaned_workflows_defaults_to_warn() {
        let env = MockEnv::new();
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");
        assert_eq!(config.startup.orphaned_workflows, OrphanStartupAction::Warn);
    }

    #[test]
    fn startup_orphaned_workflows_from_toml() {
        let dir = unique_temp_dir("harvest-config-startup-toml");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest.startup]
orphaned_workflows = "fail"
"#,
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");
        assert_eq!(config.startup.orphaned_workflows, OrphanStartupAction::Fail);
    }

    #[test]
    fn startup_orphaned_workflows_from_env() {
        let dir = unique_temp_dir("harvest-config-startup-env");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest.startup]
orphaned_workflows = "warn"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_HARVEST_STARTUP__ORPHANED_WORKFLOWS", "off");
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");
        assert_eq!(config.startup.orphaned_workflows, OrphanStartupAction::Off);
    }

    #[test]
    fn startup_orphaned_workflows_rejects_unknown_value() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_STARTUP__ORPHANED_WORKFLOWS", "explode");
        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("unknown orphaned_workflows value must fail validation");
        assert!(
            error.to_string().contains("orphaned_workflows"),
            "expected orphaned_workflows validation error, got {error}"
        );
    }

    #[test]
    fn startup_orphaned_workflows_rejects_unknown_value_from_toml() {
        // Sibling of the env-path test above: the TOML path must also reject an
        // unknown value (serde deserialization error), never silently default.
        let dir = unique_temp_dir("harvest-config-startup-toml-reject");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest.startup]
orphaned_workflows = "explode"
"#,
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("unknown orphaned_workflows TOML value must fail to load");
        let message = error.to_string();
        assert!(
            message.contains("explode") || message.contains("orphaned_workflows"),
            "expected the TOML deserialization error to reference the bad value \
             or the field, got {error}"
        );
    }

    #[test]
    fn harvest_config_redis_defaults_leave_dispatch_off() {
        let env = MockEnv::new();
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert_eq!(config.redis.url, None);
        assert_eq!(config.redis.key_prefix, "harvest");
        assert_eq!(config.redis.consumer_group, "harvest_workers");
        assert_eq!(config.redis.visibility_timeout_ms, 60_000);
        assert_eq!(config.redis.poll_interval_ms, 20);
        assert_eq!(config.redis.reconcile_interval_ms, 1_000);
        assert_eq!(
            config.redis.reconcile_batch,
            DEFAULT_DISPATCH_RECONCILE_BATCH
        );
    }

    #[test]
    fn harvest_config_redis_section_parses_from_toml() {
        let dir = unique_temp_dir("harvest-config-redis-toml");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest.redis]
key_prefix = "acme"
consumer_group = "acme_workers"
visibility_timeout_ms = 30000
poll_interval_ms = 5
reconcile_interval_ms = 250
reconcile_batch = 500
"#,
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());

        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert_eq!(config.redis.url, None);
        assert_eq!(config.redis.key_prefix, "acme");
        assert_eq!(config.redis.consumer_group, "acme_workers");
        assert_eq!(config.redis.visibility_timeout_ms, 30_000);
        assert_eq!(config.redis.poll_interval_ms, 5);
        assert_eq!(config.redis.reconcile_interval_ms, 250);
        assert_eq!(config.redis.reconcile_batch, 500);
    }

    #[test]
    fn harvest_config_redis_env_overrides_toml() {
        let dir = unique_temp_dir("harvest-config-redis-env");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest.redis]
key_prefix = "from_toml"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_HARVEST_REDIS__KEY_PREFIX", "from_env")
            .with("AUTUMN_HARVEST_REDIS__CONSUMER_GROUP", "env_workers")
            .with("AUTUMN_HARVEST_REDIS__VISIBILITY_TIMEOUT_MS", "15000")
            .with("AUTUMN_HARVEST_REDIS__POLL_INTERVAL_MS", "40")
            .with("AUTUMN_HARVEST_REDIS__RECONCILE_INTERVAL_MS", "2000")
            .with("AUTUMN_HARVEST_REDIS__RECONCILE_BATCH", "750");

        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert_eq!(config.redis.key_prefix, "from_env");
        assert_eq!(config.redis.consumer_group, "env_workers");
        assert_eq!(config.redis.visibility_timeout_ms, 15_000);
        assert_eq!(config.redis.poll_interval_ms, 40);
        assert_eq!(config.redis.reconcile_interval_ms, 2_000);
        assert_eq!(config.redis.reconcile_batch, 750);
    }

    #[test]
    fn harvest_config_redis_empty_url_env_leaves_dispatch_off() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__URL", "");

        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert_eq!(config.redis.url, None);
    }

    #[test]
    fn harvest_config_redis_rejects_a_zero_poll_interval() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__POLL_INTERVAL_MS", "0");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("a zero poll interval must fail validation");

        assert!(
            error.to_string().contains("harvest.redis.poll_interval_ms"),
            "expected a redis poll_interval_ms validation error, got {error}"
        );
    }

    #[test]
    fn harvest_config_redis_rejects_a_zero_reconcile_interval() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__RECONCILE_INTERVAL_MS", "0");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("a zero reconcile interval must fail validation");

        assert!(
            error
                .to_string()
                .contains("harvest.redis.reconcile_interval_ms"),
            "expected a redis reconcile_interval_ms validation error, got {error}"
        );
    }

    #[test]
    fn harvest_config_redis_rejects_a_zero_reconcile_batch() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__RECONCILE_BATCH", "0");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("a zero reconcile batch must fail validation");

        assert!(
            error.to_string().contains("harvest.redis.reconcile_batch"),
            "expected a redis reconcile_batch validation error, got {error}"
        );
    }

    #[test]
    fn harvest_config_redis_rejects_a_zero_visibility_timeout() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__VISIBILITY_TIMEOUT_MS", "0");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("a zero visibility timeout must fail validation");

        assert!(
            error
                .to_string()
                .contains("harvest.redis.visibility_timeout_ms"),
            "expected a redis visibility_timeout_ms validation error, got {error}"
        );
    }

    /// A build without the `redis` feature carries no channel implementation.
    /// A configured URL must therefore fail at load, not start a runtime that
    /// silently ignores it.
    #[cfg(not(feature = "redis"))]
    #[test]
    fn harvest_config_redis_url_without_the_feature_is_rejected() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__URL", "redis://127.0.0.1:6379");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("a redis url must fail validation without the redis feature");

        let message = error.to_string();
        assert!(
            message.contains("redis") && message.contains("feature"),
            "expected the error to name the `redis` cargo feature, got {error}"
        );
    }

    /// A build without the `sqlite` feature refuses the `[harvest.sqlite]`
    /// variables, so an environment-only deployment never writes to Postgres
    /// by mistake (issue #2467).
    #[cfg(not(feature = "sqlite"))]
    #[test]
    fn harvest_config_sqlite_env_without_the_feature_is_rejected() {
        for name in SQLITE_ENV_VARS {
            let env = MockEnv::new().with(name, "harvest.db");
            let error = HarvestRuntimeConfig::load_with_env(&env)
                .expect_err("a sqlite variable must fail without the sqlite feature");
            let message = error.to_string();
            assert!(
                message.contains(name) && message.contains("`sqlite` feature"),
                "{message}"
            );
        }
        // An empty value is unset, as for the other variables.
        let env = MockEnv::new().with("AUTUMN_HARVEST_SQLITE__PATH", "");
        HarvestRuntimeConfig::load_with_env(&env).expect("an empty value is unset");
    }

    /// A build with the `redis` feature accepts a configured URL.
    #[cfg(feature = "redis")]
    #[test]
    fn harvest_config_redis_url_with_the_feature_is_accepted() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__URL", "redis://127.0.0.1:6379");

        let config = HarvestRuntimeConfig::load_with_env(&env).expect("harvest config should load");

        assert_eq!(config.redis.url.as_deref(), Some("redis://127.0.0.1:6379"));
    }

    #[test]
    fn redacted_url_is_none_when_dispatch_is_off() {
        assert_eq!(HarvestRedisConfig::default().redacted_url(), None);
    }

    #[test]
    fn redacted_url_keeps_the_host_and_drops_the_credentials() {
        let config = HarvestRedisConfig {
            url: Some("redis://operator:hunter2@cache.internal:6379/2".to_owned()),
            ..HarvestRedisConfig::default()
        };

        let redacted = config.redacted_url().expect("a url is set");

        assert_eq!(redacted, "redis://cache.internal:6379/2");
        assert!(!redacted.contains("hunter2"));
        assert!(!redacted.contains("operator"));
    }

    #[test]
    fn redacted_url_leaves_a_credential_free_url_intact() {
        let config = HarvestRedisConfig {
            url: Some("rediss://cache.internal:6380".to_owned()),
            ..HarvestRedisConfig::default()
        };

        assert_eq!(
            config.redacted_url().as_deref(),
            Some("rediss://cache.internal:6380")
        );
    }

    #[test]
    fn redacted_url_ignores_an_at_sign_after_the_authority() {
        // A password in the path or query must not make the host disappear.
        let config = HarvestRedisConfig {
            url: Some("redis://cache.internal:6379/0?token=a@b".to_owned()),
            ..HarvestRedisConfig::default()
        };

        assert_eq!(
            config.redacted_url().as_deref(),
            Some("redis://cache.internal:6379/0?token=a@b")
        );
    }

    /// An unencoded `/` inside the password hides the `@` from the authority
    /// scan, so the authority cannot be isolated. Redaction fails closed
    /// (issue #1312).
    #[test]
    fn redacted_url_fails_closed_when_the_password_holds_a_slash() {
        let config = HarvestRedisConfig {
            url: Some("redis://user:pa/ss@host:6379".to_owned()),
            ..HarvestRedisConfig::default()
        };

        let redacted = config.redacted_url().expect("a url is set");

        assert!(
            !redacted.contains("pa/ss"),
            "the password must not survive redaction, got {redacted}"
        );
        assert_eq!(redacted, "<redacted>");
    }

    /// A password with no user name still leaves the host readable.
    #[test]
    fn redacted_url_drops_a_password_without_a_user_name() {
        let config = HarvestRedisConfig {
            url: Some("rediss://:pw@host/0?x=1".to_owned()),
            ..HarvestRedisConfig::default()
        };

        let redacted = config.redacted_url().expect("a url is set");

        assert_eq!(redacted, "rediss://host/0?x=1");
        assert!(!redacted.contains("pw"));
    }

    /// A string with no `://` has no authority to isolate. Redaction fails
    /// closed rather than echo the whole value.
    #[test]
    fn redacted_url_fails_closed_without_a_scheme_separator() {
        let config = HarvestRedisConfig {
            url: Some("operator:hunter2@cache.internal:6379".to_owned()),
            ..HarvestRedisConfig::default()
        };

        let redacted = config.redacted_url().expect("a url is set");

        assert_eq!(redacted, "<redacted>");
        assert!(!redacted.contains("hunter2"));
    }

    /// Every key the channel owns carries the prefix. An empty prefix collides
    /// with unrelated keys in the same Redis instance.
    #[test]
    fn harvest_config_redis_rejects_an_empty_key_prefix() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__KEY_PREFIX", "");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("an empty key prefix must fail validation");

        assert!(
            error.to_string().contains("harvest.redis.key_prefix"),
            "expected a redis key_prefix validation error, got {error}"
        );
    }

    /// Redis rejects an empty consumer group name, so the channel must reject
    /// it at load rather than at the first read.
    #[test]
    fn harvest_config_redis_rejects_an_empty_consumer_group() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__CONSUMER_GROUP", "");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("an empty consumer group must fail validation");

        assert!(
            error.to_string().contains("harvest.redis.consumer_group"),
            "expected a redis consumer_group validation error, got {error}"
        );
    }

    /// The poll interval is the blocking-read wait of an idle worker. A value
    /// above the ceiling delays the shutdown check and the reconcile sweep.
    #[test]
    fn harvest_config_redis_rejects_a_poll_interval_above_the_ceiling() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__POLL_INTERVAL_MS", "5001");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("a poll interval above the ceiling must fail validation");

        assert!(
            error.to_string().contains("harvest.redis.poll_interval_ms"),
            "expected a redis poll_interval_ms validation error, got {error}"
        );
    }

    /// A visibility timeout below the floor lets a peer recover a reference
    /// that the owning worker still holds.
    #[test]
    fn harvest_config_redis_rejects_a_visibility_timeout_below_the_floor() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_REDIS__VISIBILITY_TIMEOUT_MS", "999");

        let error = HarvestRuntimeConfig::load_with_env(&env)
            .expect_err("a visibility timeout below the floor must fail validation");

        assert!(
            error
                .to_string()
                .contains("harvest.redis.visibility_timeout_ms"),
            "expected a redis visibility_timeout_ms validation error, got {error}"
        );
    }

    /// The documented defaults sit inside every bound the validator applies.
    #[test]
    fn harvest_config_redis_defaults_pass_validation() {
        let env = MockEnv::new();

        HarvestRuntimeConfig::load_with_env(&env).expect("the redis defaults must validate");
    }

    // -----------------------------------------------------------------
    // `resolve_harvest_mode_source` (issue #1291)
    // -----------------------------------------------------------------

    #[test]
    fn mode_source_defaults_to_embedded_with_no_override() {
        let env = MockEnv::new();
        let (mode, source) = resolve_harvest_mode_source(&env).expect("resolution should succeed");
        assert_eq!(mode, HarvestMode::Embedded);
        assert_eq!(source, HarvestModeSource::Default);
    }

    #[test]
    fn mode_source_names_the_environment_variable() {
        let env = MockEnv::new().with("AUTUMN_HARVEST__MODE", "split");
        let (mode, source) = resolve_harvest_mode_source(&env).expect("resolution should succeed");
        assert_eq!(mode, HarvestMode::Split);
        assert_eq!(source, HarvestModeSource::Env);
    }

    #[test]
    fn mode_source_names_the_root_config_file() {
        let dir = unique_temp_dir("harvest-mode-source-root");
        let root_path = dir.join("autumn.toml");
        write_file(
            &root_path,
            r#"
[harvest]
mode = "external"

[harvest.database]
url = "postgres://harvest:harvest@localhost:5432/harvest"
"#,
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());

        let (mode, source) = resolve_harvest_mode_source(&env).expect("resolution should succeed");

        assert_eq!(mode, HarvestMode::External);
        assert_eq!(source, HarvestModeSource::ConfigFile(root_path));
    }

    #[test]
    fn mode_source_prefers_the_profile_file_over_the_root_file() {
        let dir = unique_temp_dir("harvest-mode-source-profile");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest]
mode = "embedded"
"#,
        );
        let profile_path = dir.join("autumn-dev.toml");
        write_file(
            &profile_path,
            r#"
[harvest]
mode = "split"

[harvest.database]
url = "postgres://harvest:harvest@localhost:5432/harvest"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_PROFILE", "dev");

        let (mode, source) = resolve_harvest_mode_source(&env).expect("resolution should succeed");

        assert_eq!(mode, HarvestMode::Split);
        assert_eq!(source, HarvestModeSource::ConfigFile(profile_path));
    }

    #[test]
    fn mode_source_env_overrides_a_config_file() {
        let dir = unique_temp_dir("harvest-mode-source-env-over-file");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest]
mode = "split"

[harvest.database]
url = "postgres://harvest:harvest@localhost:5432/harvest"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_HARVEST__MODE", "embedded");

        let (mode, source) = resolve_harvest_mode_source(&env).expect("resolution should succeed");

        assert_eq!(mode, HarvestMode::Embedded);
        assert_eq!(source, HarvestModeSource::Env);
    }

    #[test]
    fn mode_source_rejects_an_unrecognised_environment_value() {
        let env = MockEnv::new().with("AUTUMN_HARVEST__MODE", "sideways");
        let error = resolve_harvest_mode_source(&env)
            .expect_err("an unrecognised mode must fail resolution");
        assert!(error.to_string().contains("sideways"), "{error}");
    }

    // Issue #1613: the operator overlay for a code-built startup config.

    #[test]
    fn startup_overlay_keeps_the_code_value_when_the_operator_sets_nothing() {
        let code = HarvestStartupConfig {
            orphaned_workflows: OrphanStartupAction::Fail,
        };
        let resolved = code
            .with_operator_overrides(&MockEnv::new())
            .expect("an empty environment should resolve");
        assert_eq!(resolved.orphaned_workflows, OrphanStartupAction::Fail);
    }

    #[test]
    fn startup_overlay_applies_the_environment_override() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_STARTUP__ORPHANED_WORKFLOWS", "fail");
        let resolved = HarvestStartupConfig::default()
            .with_operator_overrides(&env)
            .expect("a valid override should resolve");
        assert_eq!(resolved.orphaned_workflows, OrphanStartupAction::Fail);
    }

    #[test]
    fn startup_overlay_applies_the_config_file_then_the_environment() {
        let dir = unique_temp_dir("harvest-startup-overlay");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest.startup]
orphaned_workflows = "off"
"#,
        );
        let file_only = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let resolved = HarvestStartupConfig::default()
            .with_operator_overrides(&file_only)
            .expect("the file should resolve");
        assert_eq!(resolved.orphaned_workflows, OrphanStartupAction::Off);

        let file_and_env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_HARVEST_STARTUP__ORPHANED_WORKFLOWS", "fail");
        let resolved = HarvestStartupConfig::default()
            .with_operator_overrides(&file_and_env)
            .expect("the file and the override should resolve");
        assert_eq!(resolved.orphaned_workflows, OrphanStartupAction::Fail);
    }

    // Issue #1614: the profile file follows the autumn-web profile order.

    #[test]
    fn startup_overlay_reads_the_profile_file_that_autumn_env_selects() {
        let dir = unique_temp_dir("harvest-startup-autumn-env");
        write_file(
            &dir.join("autumn-prod.toml"),
            r#"
[harvest.startup]
orphaned_workflows = "fail"
"#,
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_ENV", "production")
            .with("AUTUMN_PROFILE", "dev");
        let resolved = HarvestStartupConfig::default()
            .with_operator_overrides(&env)
            .expect("the profile file should resolve");
        assert_eq!(resolved.orphaned_workflows, OrphanStartupAction::Fail);
    }

    #[test]
    fn profile_resolution_matches_autumn_web() {
        let resolve = |pairs: &[(&str, &str)]| {
            let env = pairs
                .iter()
                .fold(MockEnv::new(), |env, (key, value)| env.with(key, value));
            resolve_profile(&env)
        };
        assert_eq!(resolve(&[("AUTUMN_ENV", "prod")]).as_deref(), Some("prod"));
        assert_eq!(
            resolve(&[("AUTUMN_ENV", "staging"), ("AUTUMN_PROFILE", "dev")]).as_deref(),
            Some("staging")
        );
        assert_eq!(
            resolve(&[("AUTUMN_ENV", " "), ("AUTUMN_PROFILE", "Development")]).as_deref(),
            Some("dev")
        );
        assert_eq!(
            resolve(&[("AUTUMN_IS_DEBUG", "0")]).as_deref(),
            Some("prod")
        );
        assert_eq!(resolve(&[]), None);
    }

    #[test]
    fn startup_overlay_ignores_unrelated_invalid_settings() {
        let env = MockEnv::new().with("AUTUMN_HARVEST__WORKER_ENABLED", "maybe");
        let resolved = HarvestStartupConfig::default()
            .with_operator_overrides(&env)
            .expect("an unrelated setting must not block the startup overlay");
        assert_eq!(resolved.orphaned_workflows, OrphanStartupAction::Warn);
    }

    #[test]
    fn startup_overlay_ignores_an_invalid_setting_outside_the_startup_table() {
        let dir = unique_temp_dir("harvest-startup-narrow");
        write_file(
            &dir.join("autumn.toml"),
            r#"
[harvest]
worker_enabled = "maybe"

[harvest.startup]
orphaned_workflows = "fail"
"#,
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let resolved = HarvestStartupConfig::default()
            .with_operator_overrides(&env)
            .expect("an invalid setting outside [harvest.startup] must not block the overlay");
        assert_eq!(resolved.orphaned_workflows, OrphanStartupAction::Fail);
    }

    #[test]
    fn startup_overlay_parse_error_does_not_quote_the_file() {
        let dir = unique_temp_dir("harvest-startup-secret");
        write_file(
            &dir.join("autumn.toml"),
            "[database]\nurl = postgres://user:hunter2@db/app\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let error = HarvestStartupConfig::default()
            .with_operator_overrides(&env)
            .expect_err("a file that is not valid TOML must refuse");
        let message = error.to_string();
        assert!(message.contains("autumn.toml"), "{message}");
        assert!(!message.contains("hunter2"), "{message}");
    }

    #[test]
    fn startup_overlay_rejects_an_invalid_startup_action() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_STARTUP__ORPHANED_WORKFLOWS", "fial");
        let error = HarvestStartupConfig::default()
            .with_operator_overrides(&env)
            .expect_err("a typo in the action must not silently become `warn`");
        assert!(error.to_string().contains("fial"), "{error}");
    }

    fn unique_temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "autumn-harvest-plugin-{label}-{}",
            uuid::Uuid::new_v4()
        ));
        fs::create_dir_all(&dir).expect("temp dir should be created");
        dir
    }

    fn write_file(path: &Path, contents: &str) {
        fs::write(path, contents)
            .unwrap_or_else(|error| panic!("failed to write {}: {error}", path.display()));
    }

    /// Issue #2478: retention follows the scheduler by default.
    #[test]
    fn retention_run_on_defaults_to_the_scheduler() {
        let config = HarvestRuntimeConfig::load_with_env(&MockEnv::new()).expect("loads");
        assert_eq!(config.retention.run_on, RetentionRunOn::Scheduler);
        assert_eq!(
            HarvestRetentionConfig::default().run_on,
            RetentionRunOn::Scheduler
        );
    }

    /// `[harvest.retention] run_on` sets the placement. The env beats the file.
    #[test]
    fn retention_run_on_from_toml_and_env() {
        let dir = unique_temp_dir("harvest-config-retention-run-on");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.retention]\nrun_on = \"all\"\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.retention.run_on, RetentionRunOn::All);

        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_HARVEST_RETENTION__RUN_ON", "scheduler");
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.retention.run_on, RetentionRunOn::Scheduler);

        for value in ["all", "ALL", "All"] {
            let env = MockEnv::new().with("AUTUMN_HARVEST_RETENTION__RUN_ON", value);
            let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
            assert_eq!(config.retention.run_on, RetentionRunOn::All, "{value}");
        }
    }

    /// Issue #2866: `[harvest.tls] key_exchange` sets the policy. The env
    /// beats the file. The default is `prefer-hybrid`.
    #[test]
    fn tls_key_exchange_from_toml_and_env() {
        use autumn_harvest::pq_tls::KxPolicy;

        let config = HarvestRuntimeConfig::load_with_env(&MockEnv::new()).expect("loads");
        assert_eq!(config.tls.key_exchange, KxPolicy::PreferHybrid);

        let dir = unique_temp_dir("harvest-config-tls-key-exchange");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.tls]\nkey_exchange = \"require-pq\"\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.tls.key_exchange, KxPolicy::RequirePq);

        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_HARVEST_TLS__KEY_EXCHANGE", "prefer-hybrid");
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.tls.key_exchange, KxPolicy::PreferHybrid);
    }

    /// A typo must stop the boot. It must not leave the policy weaker than
    /// the operator meant.
    #[test]
    fn tls_key_exchange_rejects_an_unknown_value_and_key() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_TLS__KEY_EXCHANGE", "require_pq");
        let error = HarvestRuntimeConfig::load_with_env(&env).expect_err("must refuse");
        let message = error.to_string();
        assert!(message.contains("require_pq"), "{message}");
        assert!(message.contains("prefer-hybrid, require-pq"), "{message}");

        let dir = unique_temp_dir("harvest-config-tls-key-exchange-reject");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.tls]\nkey_exchange = \"pq-only\"\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let error = HarvestRuntimeConfig::load_with_env(&env).expect_err("must refuse");
        assert!(error.to_string().contains("pq-only"), "{error}");

        write_file(
            &dir.join("autumn.toml"),
            "[harvest.tls]\nkey_exchnge = \"require-pq\"\n",
        );
        let error = HarvestRuntimeConfig::load_with_env(&env).expect_err("must refuse");
        assert!(error.to_string().contains("key_exchnge"), "{error}");
    }

    /// A typo must stop the boot. It must not turn retention off.
    #[test]
    fn retention_run_on_rejects_an_unknown_value() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_RETENTION__RUN_ON", "worker");
        let error = HarvestRuntimeConfig::load_with_env(&env).expect_err("must refuse");
        let message = error.to_string();
        assert!(message.contains("run_on"), "{message}");
        assert!(message.contains("scheduler, all"), "{message}");

        let dir = unique_temp_dir("harvest-config-retention-run-on-reject");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.retention]\nrun_on = \"everywhere\"\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let error = HarvestRuntimeConfig::load_with_env(&env).expect_err("must refuse");
        let message = error.to_string();
        assert!(message.contains("everywhere"), "{message}");

        // A TOML value must be lowercase, as for `orphaned_workflows`.
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.retention]\nrun_on = \"All\"\n",
        );
        let error = HarvestRuntimeConfig::load_with_env(&env).expect_err("must refuse");
        assert!(error.to_string().contains("All"), "{error}");
    }

    /// The labels are the config values, so an operator can paste a log
    /// line back.
    #[test]
    fn retention_run_on_labels_are_the_config_values() {
        assert_eq!(RetentionRunOn::Scheduler.as_str(), "scheduler");
        assert_eq!(RetentionRunOn::All.as_str(), "all");
        assert_eq!(RetentionRunOn::All.to_string(), "all");
    }

    fn queue_names(list: &[&str]) -> Vec<String> {
        list.iter().map(|name| (*name).to_owned()).collect()
    }

    /// The sibling form of the variable stops the boot and names the right
    /// one, so a typo cannot leave the worker unnarrowed.
    #[test]
    fn worker_queues_refuse_the_sibling_variable_form() {
        let env = MockEnv::new().with("AUTUMN_HARVEST_WORKER__QUEUES", "priority");
        let error = HarvestRuntimeConfig::load_with_env(&env).expect_err("must refuse");
        assert!(
            error
                .to_string()
                .contains("set AUTUMN_HARVEST__WORKER__QUEUES"),
            "{error}"
        );
        let error = HarvestWorkerConfig::default()
            .with_operator_overrides(&env)
            .expect_err("must refuse");
        assert!(
            error.to_string().contains("AUTUMN_HARVEST_WORKER__QUEUES"),
            "{error}"
        );
    }

    /// Issue #2479: no setting narrows the worker by default.
    #[test]
    fn worker_queues_default_to_unset() {
        let config = HarvestRuntimeConfig::load_with_env(&MockEnv::new()).expect("loads");
        assert_eq!(config.worker.queues, Vec::<String>::new());
        assert_eq!(HarvestWorkerConfig::default().queues, Vec::<String>::new());
    }

    /// `[harvest.worker] queues` sets the list. A profile file beats the root
    /// file, and the environment beats both.
    #[test]
    fn worker_queues_from_toml_profile_and_env() {
        let dir = unique_temp_dir("harvest-config-worker-queues");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.worker]\nqueues = [\"priority\", \"bulk\"]\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.worker.queues, queue_names(&["priority", "bulk"]));

        write_file(
            &dir.join("autumn-prod.toml"),
            "[harvest.worker]\nqueues = [\"bulk\"]\n",
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_ENV", "prod");
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.worker.queues, queue_names(&["bulk"]));

        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_ENV", "prod")
            .with("AUTUMN_HARVEST__WORKER__QUEUES", "priority");
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.worker.queues, queue_names(&["priority"]));
    }

    /// The variable is comma-separated. An empty value clears the list, as
    /// `AUTUMN_JOBS__PIN` does.
    #[test]
    fn worker_queues_env_is_comma_separated_and_empty_clears() {
        let env = MockEnv::new().with("AUTUMN_HARVEST__WORKER__QUEUES", " priority, bulk ,");
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.worker.queues, queue_names(&["priority", "bulk"]));

        let dir = unique_temp_dir("harvest-config-worker-queues-clear");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.worker]\nqueues = [\"priority\"]\n",
        );
        let env = MockEnv::new()
            .with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref())
            .with("AUTUMN_HARVEST__WORKER__QUEUES", "");
        let config = HarvestRuntimeConfig::load_with_env(&env).expect("loads");
        assert_eq!(config.worker.queues, Vec::<String>::new());
    }

    /// A blank name or an unknown key in `[harvest.worker]` stops the boot.
    #[test]
    fn worker_queues_refuse_a_blank_name_and_an_unknown_key() {
        let dir = unique_temp_dir("harvest-config-worker-queues-reject");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.worker]\nqueues = [\"priority\", \" \"]\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let error = HarvestRuntimeConfig::load_with_env(&env).expect_err("must refuse");
        assert!(
            error.to_string().contains("harvest.worker.queues"),
            "{error}"
        );

        write_file(
            &dir.join("autumn.toml"),
            "[harvest.worker]\nqueue = [\"priority\"]\n",
        );
        let error = HarvestRuntimeConfig::load_with_env(&env).expect_err("must refuse");
        assert!(error.to_string().contains("queue"), "{error}");
    }

    /// A standalone embedding keeps its code list unless an operator source
    /// names one.
    #[test]
    fn worker_operator_overrides_apply_over_the_code_list() {
        let code = HarvestWorkerConfig {
            queues: queue_names(&["default"]),
        };
        let kept = code
            .clone()
            .with_operator_overrides(&MockEnv::new())
            .expect("loads");
        assert_eq!(kept, code);

        let dir = unique_temp_dir("harvest-config-worker-overlay");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest]\nworker_enabled = \"not a bool\"\n[harvest.worker]\nqueues = [\"bulk\"]\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let from_file = code.clone().with_operator_overrides(&env).expect("loads");
        assert_eq!(from_file.queues, queue_names(&["bulk"]));

        let env = env.with("AUTUMN_HARVEST__WORKER__QUEUES", "priority");
        let from_env = code.with_operator_overrides(&env).expect("loads");
        assert_eq!(from_env.queues, queue_names(&["priority"]));
    }

    /// `ship_before_ack` is off by default. A file and the env turn it on,
    /// and the env beats the file.
    #[test]
    fn sqlite_ship_before_ack_is_off_by_default_and_set_by_file_or_env() {
        let config = HarvestSqliteConfig::load_with_env(&MockEnv::new()).expect("loads");
        assert!(!config.ship_before_ack);

        let dir = unique_temp_dir("harvest-config-ship-before-ack");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.sqlite]\nship_before_ack = true\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let config = HarvestSqliteConfig::load_with_env(&env).expect("loads");
        assert!(config.ship_before_ack);

        let env = env.with("AUTUMN_HARVEST_SQLITE__SHIP_BEFORE_ACK", "false");
        let config = HarvestSqliteConfig::load_with_env(&env).expect("loads");
        assert!(!config.ship_before_ack, "the env beats the file");

        let env = MockEnv::new().with("AUTUMN_HARVEST_SQLITE__SHIP_BEFORE_ACK", "maybe");
        assert!(HarvestSqliteConfig::load_with_env(&env).is_err());
    }

    /// `shared_control` is off by default. A file and the env turn it on,
    /// and the env beats the file.
    #[test]
    fn sqlite_shared_control_is_off_by_default_and_set_by_file_or_env() {
        let config = HarvestSqliteConfig::load_with_env(&MockEnv::new()).expect("loads");
        assert!(!config.shared_control);

        let dir = unique_temp_dir("harvest-config-shared-control");
        write_file(
            &dir.join("autumn.toml"),
            "[harvest.sqlite]\nshared_control = true\n",
        );
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());
        let config = HarvestSqliteConfig::load_with_env(&env).expect("loads");
        assert!(config.shared_control);

        let env = env.with("AUTUMN_HARVEST_SQLITE__SHARED_CONTROL", "false");
        let config = HarvestSqliteConfig::load_with_env(&env).expect("loads");
        assert!(!config.shared_control, "the env beats the file");

        let env = MockEnv::new().with("AUTUMN_HARVEST_SQLITE__SHARED_CONTROL", "maybe");
        assert!(HarvestSqliteConfig::load_with_env(&env).is_err());
    }
}
