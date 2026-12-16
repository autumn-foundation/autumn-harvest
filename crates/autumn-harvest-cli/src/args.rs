//! Top-level arguments, output formats and the API request shape.

use super::BULK_DLQ_TIMEOUT;
use super::DEFAULT_BASE_URL;
use super::DEFAULT_HTTP_TIMEOUT_SECS;
use super::SERVER_WAIT_SLACK_SECS;
use super::UPDATE_WAIT_DEFAULT_SECS;
use super::admin_requests::activity_request;
use super::admin_requests::audit_request;
use super::admin_requests::batch_request;
use super::admin_requests::completion_delivery_request;
use super::admin_requests::concurrency_request;
use super::admin_requests::dag_request;
use super::admin_requests::dead_letter_request;
use super::admin_requests::gate_request;
use super::admin_requests::legal_hold_request;
use super::admin_requests::queue_request;
use super::admin_requests::rate_limit_request;
use super::admin_requests::retention_request;
use super::admin_requests::schedule_request;
use super::admin_requests::start_batch_request;
use super::admin_requests::throttle_request;
use super::agents;
use super::backup_verify::BackupVerifyFormat;
use super::commands::Commands;
use super::error::CliError;
use super::partition::ExpectGeneration;
use super::partition::parse_expect_generation;
use super::paths::worker_request;
use super::resource_commands::DeadLetterCommand;
use super::resource_commands::OverridesCommand;
use super::retirement::retirement_check_request;
use super::shard::shard_request;
use super::token::token_request;
use super::workflow_commands::WorkflowCommand;
use super::workflow_requests::build_routing_request;
use super::workflow_requests::canary_request;
use super::workflow_requests::handoff_request;
use super::workflow_requests::history_request;
use super::workflow_requests::usage_request;
use super::workflow_requests::version_usage_request;
use super::workflow_requests::workflow_request;
use super::workflow_tables::workflow_reachability_request;
use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use serde_json::Value;

/// Top-level CLI arguments for the `harvest` binary.
#[derive(Debug, Parser)]
#[command(
    name = "harvest",
    version,
    about = "Manage autumn-harvest workflows and DAGs"
)]
pub struct Cli {
    /// Base URL where the Harvest management API is mounted.
    #[arg(
        long,
        global = true,
        env = "HARVEST_URL",
        default_value = DEFAULT_BASE_URL
    )]
    pub(crate) base_url: String,

    /// Bearer token to send with every request.
    #[arg(long, global = true, env = "HARVEST_TOKEN", hide_env_values = true)]
    pub(crate) token: Option<String>,

    /// Operator identity recorded in the audit trail for mutating commands.
    /// Only sent on POST/PATCH/DELETE requests as `x-harvest-actor`.
    /// If omitted, the server defaults to `"anonymous"` (acceptable only for dev).
    #[arg(long, global = true, env = "HARVEST_ACTOR")]
    pub(crate) actor: Option<String>,

    /// Correlation request-id forwarded as `x-request-id` on mutating commands.
    #[arg(long, global = true, env = "HARVEST_REQUEST_ID")]
    pub(crate) request_id: Option<String>,

    /// Output format for successful API responses.
    #[arg(long, global = true, value_enum, default_value = "pretty-json")]
    pub(crate) output: OutputFormat,

    /// Seconds an HTTP request to the management API may take (issue #1832).
    ///
    /// A request that gets no full response in this time fails. For
    /// `events tail`, it bounds the wait for the response headers only.
    #[arg(
        long,
        global = true,
        env = "HARVEST_HTTP_TIMEOUT_SECS",
        default_value_t = DEFAULT_HTTP_TIMEOUT_SECS,
        value_parser = clap::value_parser!(u64).range(1..=3600)
    )]
    pub(crate) http_timeout_secs: u64,

    #[command(subcommand)]
    pub(crate) command: Commands,
}

/// Successful response output format.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum OutputFormat {
    /// Pretty-printed JSON.
    PrettyJson,
    /// Compact JSON for scripts.
    Json,
}

/// Cross-region disaster-recovery operator commands (issue #954).
///
/// All three talk to shard databases directly, never to the management API.
/// During a regional failover the management API may be what is down. The
/// fence must be reachable when the region is not.
#[derive(Subcommand, Debug)]
pub enum DrCommand {
    /// Report each shard's write-authority epoch and measured RPO.
    ///
    /// Read-only, safe at any time, and the first thing to run when deciding
    /// whether to fail over: it shows the RPO you would be accepting.
    Status {
        /// A shard database DSN. Repeat once per shard. Accepts a bare DSN or
        /// an explicit `<shard_id>=<dsn>` pair; an unprefixed DSN takes its
        /// POSITIONAL index as its shard id.
        #[arg(long = "shard", value_name = "DSN", required = true)]
        shards: Vec<String>,

        /// Slot-name prefix identifying this shard's DR replication.
        ///
        /// Must match the workers' `replication_slot_prefix`. Without a prefix,
        /// every walsender for the database counts as a DR standby. That
        /// includes an unrelated logical-decoding consumer, such as a CDC
        /// pipeline. A shard whose real cross-region subscriber disconnected
        /// would then report itself protected.
        #[arg(long, value_name = "PREFIX", default_value = "harvest_dr")]
        slot_prefix: String,

        /// Output format.
        #[arg(long, short = 'o', value_enum, default_value = "text")]
        format: DrFormat,
    },

    /// **Revoke the old region's write authority**: bump each shard's epoch.
    ///
    /// This is the fence. Every worker pinned to the previous epoch — in
    /// EITHER region — stops. Run it on the promoted primary, on every shard,
    /// before starting any workers.
    Fence {
        /// A shard database DSN. Repeat once per shard.
        ///
        /// Supply EVERY shard. Fencing a subset leaves a half-failed-over
        /// cluster taking live cross-shard traffic, which converts bounded,
        /// known skew into unbounded skew (see docs/cross-region-dr.md).
        #[arg(long = "shard", value_name = "DSN", required = true)]
        shards: Vec<String>,

        /// Why this fence is being applied. Recorded in
        /// `harvest_shard_generation.fenced_reason`.
        ///
        /// Required, not optional: an unattributable epoch bump found three
        /// months later is indistinguishable from a mistake.
        #[arg(long, value_name = "TEXT", required = true)]
        reason: String,

        /// Who is applying it. Recorded in `fenced_by`.
        #[arg(
            long,
            value_name = "NAME",
            env = "HARVEST_ACTOR",
            default_value = "unknown"
        )]
        actor: String,

        /// Acknowledge that this stops every worker pinned to the old epoch.
        ///
        /// Deliberately long and unpleasant to type. A fence during a healthy
        /// week is a fleet-wide outage recovered only by restarting the fleet.
        #[arg(long = "i-understand-this-stops-the-fleet", required = true)]
        confirm: bool,

        /// Fence a shard that has no fencing row yet, creating one.
        ///
        /// Off by default, as a safety guard. A shard with no row has never
        /// been pinned by a worker, so there is nothing to fence. The likely
        /// cause of an absent row is a **wrong shard id**. `--shard <dsn>` with
        /// no `<id>=` prefix takes its *positional index* as the shard id. One
        /// mis-ordered DSN then creates a phantom row, bumps it and prints
        /// success. It fences nobody while the operator believes the region is
        /// fenced. Refusing is the loud outcome.
        #[arg(long)]
        provision: bool,

        /// Fence a database that still looks like a live primary.
        ///
        /// By default this refuses a target that is not in recovery **and**
        /// still has connected standbys. That is a healthy primary, not the
        /// standby you just promoted. That combination is the signature of a
        /// mis-typed DSN. The cost of an error is a self-inflicted fleet-wide
        /// outage on a region that was fine.
        #[arg(long)]
        force: bool,

        /// Output format.
        #[arg(long, short = 'o', value_enum, default_value = "text")]
        format: DrFormat,
    },

    /// Finish promoting a standby: advance every sequence to match the data.
    ///
    /// **Required after promoting a LOGICAL standby.** Logical replication
    /// copies rows but not sequence values. A promoted logical standby holds
    /// every replicated `harvest_events` row, but `harvest_events_id_seq` still
    /// sits where it started. The first append of the new primary then fails on
    /// a duplicate key.
    ///
    /// This verb is separate from `fence` on purpose. Folded into `fence`, it
    /// would let an operator fence a shard and never advance its sequences.
    /// The operator would discover it only when the first workflow tried to
    /// make progress. Harmless and idempotent on a physical replica, which
    /// replicates sequences already.
    Promote {
        /// A promoted shard database DSN. Repeat once per shard.
        #[arg(long = "shard", value_name = "DSN", required = true)]
        shards: Vec<String>,

        /// Output format.
        #[arg(long, short = 'o', value_enum, default_value = "text")]
        format: DrFormat,
    },
}

/// Output format for `harvest dr`.
///
/// This is a **local** flag (`--format` / `-o`); it is deliberately distinct
/// from the global `--output`, which formats management-API responses that
/// these commands never make.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum DrFormat {
    /// Human-readable table.
    #[default]
    Text,
    /// Machine-readable JSON.
    Json,
}

/// `harvest partition` — inspect and manage the opt-in partitioned
/// `harvest_events` layout (issue #958).
///
/// Every subcommand is shard-local by construction. A shard is a database, so
/// each `--shard` DSN is acted on independently. The outcome of one shard
/// never depends on another.
#[derive(Debug, Subcommand)]
pub enum PartitionCommand {
    /// Report each shard's layout, partitions, and what the sweeper would do.
    ///
    /// Read-only and safe at any time. Run it first to ask "why has space not
    /// come back?". The `blocked` column names each cohort the sweeper
    /// considered and the reason it was left alone.
    Status {
        /// A shard database DSN. Repeat once per shard. Accepts a bare DSN or
        /// an explicit `<shard_id>=<dsn>` pair; an unprefixed DSN takes its
        /// POSITIONAL index as its shard id.
        #[arg(long = "shard", value_name = "DSN", required = true)]
        shards: Vec<String>,

        /// Output format.
        #[arg(long, short = 'o', value_enum, default_value = "text")]
        format: DrFormat,
    },

    /// Print the SQL that converts a **large live** table, without running it.
    ///
    /// Emits the operator-run plan whose expensive steps sit OUTSIDE the
    /// exclusive lock window (`CREATE INDEX CONCURRENTLY`, `NOT VALID` +
    /// `VALIDATE CONSTRAINT`), leaving a metadata-only swap. Use this instead
    /// of `enable` on any table big enough that an index build inside a
    /// transaction would hold `ACCESS EXCLUSIVE` longer than you can afford.
    ///
    /// Needs no database connection: it prints a plan for you to review.
    Plan {
        /// Cohort width in seconds. Governs both reclamation granularity and
        /// the live partition count (retention horizon / width + lookahead).
        #[arg(long, value_name = "SECONDS", default_value_t = autumn_harvest::partition::DEFAULT_COHORT_WIDTH_SECS)]
        cohort_width_secs: i64,

        /// How many cohorts ahead of "now" the engine keeps pre-created.
        #[arg(long, value_name = "N", default_value_t = autumn_harvest::partition::DEFAULT_LOOKAHEAD_COHORTS)]
        lookahead_cohorts: u32,

        /// Omit the phase-1 guard that refuses when a logical-replication
        /// publication covers `harvest_events` without
        /// `publish_via_partition_root`.
        ///
        /// Set this only when the subscriber runs the partitioned layout too.
        /// Without it, an operator who has done exactly that could use this
        /// override on `enable`. They could not use it on the large-table
        /// plan — the only path large deployments are told to use.
        #[arg(long = "allow-incompatible-publications")]
        allow_incompatible_publications: bool,
    },

    /// **Convert this shard to the partitioned layout.**
    ///
    /// One transaction under a bounded `lock_timeout`, so a failure leaves the
    /// deployment exactly as it was. Instant on an empty table. On a populated
    /// one, the existing table is attached WHOLE as the pre-cutover partition,
    /// so no row is copied or rewritten. The index builds and constraint
    /// validation still happen inside the lock window.
    ///
    /// On a large live table use `plan` instead.
    Enable {
        /// A shard database DSN. Repeat once per shard.
        #[arg(long = "shard", value_name = "DSN", required = true)]
        shards: Vec<String>,

        /// Cohort width in seconds.
        #[arg(long, value_name = "SECONDS", default_value_t = autumn_harvest::partition::DEFAULT_COHORT_WIDTH_SECS)]
        cohort_width_secs: i64,

        /// How many cohorts ahead of "now" to pre-create.
        #[arg(long, value_name = "N", default_value_t = autumn_harvest::partition::DEFAULT_LOOKAHEAD_COHORTS)]
        lookahead_cohorts: u32,

        /// Seconds to wait for `ACCESS EXCLUSIVE` on `harvest_events` before
        /// giving up. Failing fast is correct: a conversion that queues behind
        /// a long transaction blocks every append behind it.
        #[arg(long, value_name = "SECONDS", default_value_t = 5)]
        lock_timeout_secs: u64,

        /// Acknowledge that this takes a brief exclusive lock on
        /// `harvest_events`, during which appends wait.
        ///
        /// Deliberately unpleasant to type: on a populated table the window
        /// covers two index builds and a full-table constraint validation.
        #[arg(long = "i-understand-the-lock-window")]
        confirm: bool,

        /// The DR generation that holds write authority (issue #1823).
        ///
        /// Required on a shard database that carries a DR marker. Read it
        /// from `harvest dr status` against the promoted primary. `N` applies
        /// to every shard. `<ID>=<N>` applies to one shard and overrides `N`.
        /// Repeat it once per shard. The command refuses a shard at any other
        /// generation, so a stale DSN to a demoted primary writes nothing.
        #[arg(long = "expect-generation", value_name = "[ID=]N", value_parser = parse_expect_generation)]
        expect_generation: Vec<ExpectGeneration>,

        /// Convert even when a logical-replication publication covers
        /// `harvest_events` without `publish_via_partition_root`.
        ///
        /// Such a publication would send the partitioned table's rows under
        /// leaf partition names the standby has no tables for, stopping the
        /// subscription. Set this only when the subscriber runs the
        /// partitioned layout too.
        #[arg(long = "allow-incompatible-publications")]
        allow_incompatible_publications: bool,

        /// Output format.
        #[arg(long, short = 'o', value_enum, default_value = "text")]
        format: DrFormat,
    },

    /// Run one maintenance pass now instead of waiting for a retention tick.
    ///
    /// Drains the `DEFAULT` partition, extends the lookahead window, then
    /// sweeps droppable cohorts. The retention janitor does exactly this every
    /// tick. This command is for incident response, and for a deployment with
    /// history retention disabled, where no janitor runs.
    ///
    /// This command never exports a partition. On a shard whose engine exports
    /// aged partitions (issue #2009), it drops nothing and reports
    /// `export required, but no archiver is set`.
    Maintain {
        /// A shard database DSN. Repeat once per shard.
        #[arg(long = "shard", value_name = "DSN", required = true)]
        shards: Vec<String>,

        /// How many cohorts ahead of "now" to keep pre-created.
        #[arg(long, value_name = "N", default_value_t = autumn_harvest::partition::DEFAULT_LOOKAHEAD_COHORTS)]
        lookahead_cohorts: u32,

        /// Maximum partitions to drop in this pass.
        #[arg(long, value_name = "N", default_value_t = 32)]
        max_drops: usize,

        /// The DR generation that holds write authority (issue #1823).
        ///
        /// Required on a shard database that carries a DR marker. Read it
        /// from `harvest dr status` against the promoted primary. `N` applies
        /// to every shard. `<ID>=<N>` applies to one shard and overrides `N`.
        /// Repeat it once per shard. The command refuses a shard at any other
        /// generation, so a stale DSN to a demoted primary writes nothing.
        #[arg(long = "expect-generation", value_name = "[ID=]N", value_parser = parse_expect_generation)]
        expect_generation: Vec<ExpectGeneration>,

        /// Output format.
        #[arg(long, short = 'o', value_enum, default_value = "text")]
        format: DrFormat,
    },

    /// **Revert this shard to the ordinary unpartitioned table.**
    ///
    /// The escape hatch. Copies every surviving row back into a plain table and
    /// restores the foreign key, so it REWRITES THE WHOLE TABLE. Schedule a
    /// window for it on anything large.
    Disable {
        /// A shard database DSN. Repeat once per shard.
        #[arg(long = "shard", value_name = "DSN", required = true)]
        shards: Vec<String>,

        /// Acknowledge that this rewrites `harvest_events` in full.
        #[arg(long = "i-understand-this-rewrites-the-table")]
        confirm: bool,

        /// The DR generation that holds write authority (issue #1823).
        ///
        /// Required on a shard database that carries a DR marker. Read it
        /// from `harvest dr status` against the promoted primary. `N` applies
        /// to every shard. `<ID>=<N>` applies to one shard and overrides `N`.
        /// Repeat it once per shard. The command refuses a shard at any other
        /// generation, so a stale DSN to a demoted primary writes nothing.
        #[arg(long = "expect-generation", value_name = "[ID=]N", value_parser = parse_expect_generation)]
        expect_generation: Vec<ExpectGeneration>,

        /// Output format.
        #[arg(long, short = 'o', value_enum, default_value = "text")]
        format: DrFormat,
    },
}

/// `harvest backup` subcommands (issue #943).
#[derive(Debug, Subcommand)]
pub enum BackupCommand {
    /// Verify a restored (scratch) snapshot is resumable.
    Verify {
        /// A scratch-database DSN to inspect. Repeat once per shard. Accepts a
        /// bare DSN or an explicit `<shard_id>=<dsn>` pair. An unprefixed DSN
        /// takes its POSITIONAL index as its shard id (first `--shard` is
        /// shard `0`, second is shard `1`, ...). Prefix explicitly whenever
        /// your shard ids are not `0..n`.
        ///
        /// Supply EVERY shard: a cross-shard reference into a shard that was
        /// not supplied is reported as an advisory, never silently passed.
        #[arg(long = "shard", value_name = "DSN", required = true)]
        shards: Vec<String>,

        /// A live (production) DSN to guard against. When a `--shard` target
        /// resolves to the same `(host, port, database)`, the run is refused
        /// unless `--i-know-this-is-scratch` is passed.
        ///
        /// Repeat once per live shard: a fleet whose other shards are not
        /// named here is NOT guarded against, and the run warns saying so.
        #[arg(
            long = "live-dsn",
            value_name = "DSN",
            env = "HARVEST_DATABASE_URL",
            hide_env_values = true
        )]
        live_dsn: Vec<String>,

        /// Acknowledge that every `--shard` target is a throwaway scratch copy,
        /// overriding the live-DSN guard.
        #[arg(long, default_value_t = false)]
        i_know_this_is_scratch: bool,

        /// Output format: human-readable `text` (default) or machine-readable
        /// `json`.
        #[arg(long, value_enum, default_value_t)]
        format: BackupVerifyFormat,

        /// How many non-terminal histories to sample and replay per shard.
        #[arg(long, default_value_t = 50)]
        replay_sample: usize,

        /// Worker-heartbeat staleness threshold, in seconds, for the
        /// dead-worker and broken-session probes.
        #[arg(long, default_value_t = 60)]
        worker_stale_secs: i64,

        /// Rows read per coherence probe.
        ///
        /// For the cross-shard reference scan this is a *page* size, not a
        /// ceiling: that scan pages through complete owner groups until the
        /// shard is exhausted. Raise it only if the report says a single
        /// execution carries more reference events than one page.
        #[arg(long, default_value_t = 1000)]
        probe_limit: i64,

        /// The shard a pre-sharding (unencoded) target id resolves to.
        ///
        /// Must match the fleet's configured default shard (`ShardRouter`'s
        /// `default_shard`), not whichever `--shard` happens to observe the
        /// reference. Every runtime routing path falls back to the fleet
        /// default for an unencoded id. This check must agree with them, or
        /// it reports a false `child_execution_missing` /
        /// `external_target_missing` on a fleet migrated from pre-sharding
        /// ids. Defaults to `0`, the overwhelmingly common configuration.
        #[arg(long, default_value_t = 0)]
        default_shard: i32,
    },
}

/// Output format for the `det-check` subcommand (issue #778).
///
/// This is a **local** flag (`--format`); it is deliberately distinct from the
/// global `--output` used for API responses.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum DetCheckFormat {
    /// Human-readable one-line-per-finding text (default).
    #[default]
    Text,
    /// Machine-readable `DetCheckReport` JSON for CI consumption.
    Json,
}

/// Output format for the `schema check` subcommand (issue #794).
///
/// This is a **local** flag (`--format`); it is deliberately distinct from the
/// global `--output` used for API responses.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum SchemaCheckFormat {
    /// Human-readable `workflow.role: <field_path> — <verdict> — <reason>`
    /// lines (default).
    #[default]
    Text,
    /// Machine-readable diff JSON for CI consumption.
    Json,
}

/// Output format for the `migrate` subcommands (issue #1240).
///
/// This is a **local** flag (`--format`); it is deliberately distinct from the
/// global `--output` used for API responses.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum MigrateFormat {
    /// Human-readable per-database summary (default).
    #[default]
    Text,
    /// Machine-readable JSON for deploy pipelines.
    Json,
}

/// Project template flavour for `harvest new` (issue #692).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum ScaffoldTemplate {
    /// One `#[workflow]` calling one `#[activity]`, `HarvestPlugin` wiring, a
    /// `compose.yaml` Postgres, and a README with the exact run steps.
    #[default]
    Minimal,
}

/// Signal reapply policy for `workflow reset`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum ResetSignalReapply {
    /// Discard undelivered signals on the source execution.
    Drop,
    /// Re-enqueue undelivered source signals onto the fork.
    Buffer,
}

impl ResetSignalReapply {
    pub(crate) const fn as_wire(self) -> &'static str {
        match self {
            Self::Drop => "drop",
            Self::Buffer => "buffer",
        }
    }
}

/// Execution-state scope for version-gate usage reports.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum VersionUsageStateGroup {
    /// Include only executions that may still replay old branches.
    Active,
    /// Include only terminal executions.
    Terminal,
    /// Include active and terminal executions.
    All,
}

impl VersionUsageStateGroup {
    pub(crate) const fn as_wire(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Terminal => "terminal",
            Self::All => "all",
        }
    }
}

/// Payload policy for history exports.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum HistoryExportPayloadPolicy {
    /// Redact payload-bearing fields and emit deterministic summaries.
    Redacted,
    /// Emit raw payloads for private replay fixtures. Sensitive.
    Full,
}

impl HistoryExportPayloadPolicy {
    pub(crate) const fn as_wire(self) -> &'static str {
        match self {
            Self::Redacted => "redacted",
            Self::Full => "full",
        }
    }
}

/// Execution-state scope for batch history exports.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum HistoryExportStateGroup {
    /// Include only executions that can still run or replay.
    Active,
    /// Include only terminal executions.
    Terminal,
    /// Include active and terminal executions.
    All,
}

impl HistoryExportStateGroup {
    pub(crate) const fn as_wire(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Terminal => "terminal",
            Self::All => "all",
        }
    }
}

/// HTTP method used by a management API request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApiMethod {
    /// HTTP GET.
    Get,
    /// HTTP PATCH.
    Patch,
    /// HTTP POST.
    Post,
    /// HTTP PUT. It replaces a whole value, such as a refine policy
    /// (issue #2394).
    Put,
    /// HTTP DELETE.
    Delete,
}

/// Thin request description built from CLI arguments.
#[derive(Debug, Eq, PartialEq)]
pub struct ApiRequest {
    /// HTTP method.
    pub method: ApiMethod,
    /// Path relative to the configured Harvest API mount.
    pub path: String,
    /// Optional JSON request body.
    pub body: Option<Value>,
}

impl Cli {
    /// The `--http-timeout-secs` value (issue #1832).
    #[must_use]
    pub const fn http_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.http_timeout_secs)
    }

    /// The timeout for this command's API request (issue #1832).
    ///
    /// It is [`Self::http_timeout`], raised for a command that is slow by
    /// design. `workflow update --wait completed` waits on the server for its
    /// `--timeout-secs`. A bulk DLQ command that writes gets at least
    /// [`BULK_DLQ_TIMEOUT`].
    #[must_use]
    pub fn request_timeout(&self) -> std::time::Duration {
        let floor = match &self.command {
            Commands::Workflow {
                command:
                    WorkflowCommand::Update {
                        wait, timeout_secs, ..
                    },
            } if wait != "admitted" => std::time::Duration::from_secs(
                timeout_secs
                    .unwrap_or(UPDATE_WAIT_DEFAULT_SECS)
                    .saturating_add(SERVER_WAIT_SLACK_SECS),
            ),
            Commands::Dlq {
                command:
                    DeadLetterCommand::Redrive { dry_run: false, .. }
                    | DeadLetterCommand::BulkReplay { dry_run: false, .. }
                    | DeadLetterCommand::BulkDiscard { dry_run: false, .. },
            } => BULK_DLQ_TIMEOUT,
            _ => std::time::Duration::ZERO,
        };
        self.http_timeout().max(floor)
    }

    /// Build the management API request represented by these CLI arguments.
    ///
    /// # Errors
    ///
    /// Returns an error when inline JSON cannot be parsed or JSON file/stdin
    /// input cannot be read.
    pub fn api_request(&self) -> Result<ApiRequest, CliError> {
        match &self.command {
            Commands::Health => Ok(ApiRequest::get("/health")),
            Commands::Preflight => Ok(ApiRequest::get("/admin/preflight")),
            Commands::Shard { command } => Ok(shard_request(command)),
            Commands::Agents { command } => agents::agent_request(command),
            Commands::Workflow { command } => workflow_request(command),
            Commands::History { command } => Ok(history_request(command)),
            Commands::LegalHold { command } => Ok(legal_hold_request(command)),
            Commands::Handoff { command } => handoff_request(command),
            Commands::Dag { command } => dag_request(command, self.actor.as_deref()),
            Commands::Schedule { command } => schedule_request(command),
            Commands::Dlq { command } => Ok(dead_letter_request(command)),
            Commands::CompletionDelivery { command } => Ok(completion_delivery_request(command)),
            Commands::Retention { command } => Ok(retention_request(command)),
            Commands::Queue { command } => queue_request(command),
            Commands::Activity { command } => activity_request(command),
            Commands::Concurrency { command } => Ok(concurrency_request(command)),
            Commands::RateLimit { command } => Ok(rate_limit_request(command)),
            Commands::Throttle { command } => Ok(throttle_request(command)),
            Commands::Batch { command } => batch_request(command),
            Commands::Audit { command } => Ok(audit_request(command)),
            Commands::Gate { command } => gate_request(command),
            Commands::Token { command } => Ok(token_request(command)),
            Commands::Worker { command } => Ok(worker_request(command)),
            Commands::Usage {
                from,
                to,
                group_by,
                json: _,
            } => Ok(usage_request(from, to, group_by.as_deref())),
            Commands::VersionUsage {
                workflow_name,
                change_id,
                recorded_version,
                state_group,
                shard_id,
                guard,
            } => Ok(version_usage_request(
                workflow_name.as_deref(),
                change_id.as_deref(),
                *recorded_version,
                *state_group,
                *shard_id,
                *guard,
            )),
            Commands::VersionGateRetirement {
                change_id,
                min_safe_version,
                workflow_name,
                state_group,
                shard_id,
                check: _,
            } => Ok(retirement_check_request(
                change_id,
                *min_safe_version,
                workflow_name.as_deref(),
                *state_group,
                *shard_id,
            )),
            Commands::WorkflowTypes { command } => Ok(workflow_reachability_request(command)),
            Commands::Overrides {
                command: OverridesCommand::List,
            } => Ok(ApiRequest::get("/admin/overrides")),
            Commands::Tui => unreachable!("Tui command handles its own requests"),
            Commands::Events { .. } => unreachable!("Events command handles its own requests"),
            Commands::StartBatch {
                file,
                items_json,
                atomic,
            } => start_batch_request(file.as_deref(), items_json.as_deref(), *atomic),
            Commands::Canary {
                sample_size,
                workflow_name,
                queue,
                json: _,
            } => Ok(canary_request(
                *sample_size,
                workflow_name.as_deref(),
                queue.as_deref(),
            )),
            Commands::Build { command } => Ok(build_routing_request(command)),
            // Locally-executed commands return from `run` before the
            // API-request mapper is reached, so none of them can arrive here.
            // They share one arm. A three-line arm per command pushed this
            // function past `too_many_lines`, and the next local command would
            // do so again.
            cmd @ (Commands::Backup { .. }
            | Commands::Dr { .. }
            | Commands::Partition { .. }
            | Commands::DetCheck { .. }
            | Commands::Debug { .. }
            | Commands::Schema { .. }
            | Commands::Migrate { .. }
            | Commands::New { .. }) => {
                unreachable!("{cmd:?} handles its own execution locally")
            }
        }
    }
}

impl ApiRequest {
    pub(crate) fn get(path: impl Into<String>) -> Self {
        Self {
            method: ApiMethod::Get,
            path: path.into(),
            body: None,
        }
    }

    pub(crate) fn patch(path: impl Into<String>, body: Value) -> Self {
        Self {
            method: ApiMethod::Patch,
            path: path.into(),
            body: Some(body),
        }
    }

    pub(crate) fn post(path: impl Into<String>, body: Option<Value>) -> Self {
        Self {
            method: ApiMethod::Post,
            path: path.into(),
            body,
        }
    }

    pub(crate) fn put(path: impl Into<String>, body: Option<Value>) -> Self {
        Self {
            method: ApiMethod::Put,
            path: path.into(),
            body,
        }
    }
}
