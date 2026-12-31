//! Subcommand trees for debug, migrate, schema, routing, history, audit, gate, token and shard.

use super::agents;
use super::args::BackupCommand;
use super::args::DetCheckFormat;
use super::args::DrCommand;
use super::args::HistoryExportPayloadPolicy;
use super::args::HistoryExportStateGroup;
use super::args::MigrateFormat;
use super::args::PartitionCommand;
use super::args::ScaffoldTemplate;
use super::args::SchemaCheckFormat;
use super::args::VersionUsageStateGroup;
use super::partition::ExpectGeneration;
use super::partition::parse_expect_generation;
use super::resource_commands::ActivityCommand;
use super::resource_commands::BatchCommand;
use super::resource_commands::CompletionDeliveryCommand;
use super::resource_commands::ConcurrencyCommand;
use super::resource_commands::DeadLetterCommand;
use super::resource_commands::EventsCommand;
use super::resource_commands::LegalHoldCommand;
use super::resource_commands::OverridesCommand;
use super::resource_commands::QueueCommand;
use super::resource_commands::RateLimitCommand;
use super::resource_commands::RetentionCommand;
use super::resource_commands::ScheduleCommand;
use super::resource_commands::ThrottleCommand;
use super::resource_commands::WorkerCommand;
use super::workflow_commands::DagCommand;
use super::workflow_commands::HandoffCommand;
use super::workflow_commands::WorkflowCommand;
use clap::Subcommand;
use std::path::PathBuf;

/// `harvest debug` subcommands (issue #949).
#[derive(Debug, Subcommand)]
pub enum DebugCommand {
    /// Step through a recorded history, with optional breakpoints.
    Replay {
        /// Path to an exported `HistorySnapshot` JSON file.
        #[arg(value_name = "HISTORY")]
        history: PathBuf,
        /// Output format: human-readable `text` (default) or machine-readable
        /// `json` (the full `ReplayTrace`).
        #[arg(long, value_enum, default_value_t)]
        format: crate::debug::DebugFormat,
        /// Jump straight to this step index and inspect it.
        #[arg(long, value_name = "N", conflicts_with_all = ["break_at_event_type", "break_at_index", "break_at_activity", "break_at_signal"])]
        step: Option<usize>,
        /// Run to the first step whose event type matches.
        #[arg(long, value_name = "TYPE", conflicts_with_all = ["break_at_index", "break_at_activity", "break_at_signal"])]
        break_at_event_type: Option<String>,
        /// Run to this exact event index.
        #[arg(long, value_name = "N", conflicts_with_all = ["break_at_activity", "break_at_signal"])]
        break_at_index: Option<usize>,
        /// Run to the first step that schedules this activity.
        #[arg(long, value_name = "NAME", conflicts_with = "break_at_signal")]
        break_at_activity: Option<String>,
        /// Run to the first step that receives (or waits for) this signal.
        #[arg(long, value_name = "NAME")]
        break_at_signal: Option<String>,
        /// Cap the number of steps materialised (guards a pathological history).
        #[arg(long, value_name = "N")]
        max_steps: Option<usize>,
        /// Open the interactive stepper instead of printing.
        #[arg(long, default_value_t = false, conflicts_with = "format")]
        tui: bool,
    },
    /// Diff two recorded histories and report the first divergence.
    ///
    /// Exits `1` when a divergence is found, mirroring `diff(1)`, so this is
    /// usable directly as a CI gate.
    Diff {
        /// The baseline history (the "old build" recording).
        #[arg(value_name = "LEFT")]
        left: PathBuf,
        /// The candidate history (the "new build" recording).
        #[arg(value_name = "RIGHT")]
        right: PathBuf,
        /// Output format: human-readable `text` (default) or machine-readable
        /// `json` (the full `TraceDiff`).
        #[arg(long, value_enum, default_value_t)]
        format: crate::debug::DebugFormat,
    },
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Check management API health.
    Health,
    /// Run read-only deployment readiness checks.
    Preflight,
    /// Inspect shard rollout readiness.
    Shard {
        #[command(subcommand)]
        command: ShardCommand,
    },
    /// List, describe, pause, resume and erase durable agents (issue #2267),
    /// and operate their profile overlays (issue #2374). Show, set and reset
    /// the sampling policy of an agent kind (issue #2439).
    #[command(alias = "agent")]
    Agents {
        #[command(subcommand)]
        command: agents::AgentCommand,
    },
    /// Manage workflow executions.
    #[command(alias = "workflows")]
    Workflow {
        #[command(subcommand)]
        command: WorkflowCommand,
    },
    /// Export workflow histories for replay fixtures and diagnostics.
    History {
        #[command(subcommand)]
        command: HistoryCommand,
    },
    /// Place or release a per-execution legal hold (issue #747).
    #[command(alias = "legal-holds")]
    LegalHold {
        #[command(subcommand)]
        command: LegalHoldCommand,
    },
    /// Inspect and resolve external activity handoffs.
    #[command(
        alias = "handoffs",
        alias = "external-handoff",
        alias = "external-handoffs"
    )]
    Handoff {
        #[command(subcommand)]
        command: HandoffCommand,
    },
    /// Manage DAG schedules and runs.
    #[command(alias = "dags")]
    Dag {
        #[command(subcommand)]
        command: DagCommand,
    },
    /// List the operator overrides of schedules, run defaults and activity
    /// defaults (issue #2388).
    #[command(alias = "override")]
    Overrides {
        #[command(subcommand)]
        command: OverridesCommand,
    },
    /// Manage workflow and DAG schedules (issue #91).
    #[command(alias = "schedules")]
    Schedule {
        #[command(subcommand)]
        command: ScheduleCommand,
    },
    /// Manage dead-lettered tasks.
    #[command(alias = "dead-letter", alias = "dead-letters")]
    Dlq {
        #[command(subcommand)]
        command: DeadLetterCommand,
    },
    /// Inspect and redrive durable completion-callback deliveries (issue #605).
    #[command(alias = "completion-deliveries", alias = "callbacks")]
    CompletionDelivery {
        #[command(subcommand)]
        command: CompletionDeliveryCommand,
    },
    /// Retention janitor operations.
    Retention {
        #[command(subcommand)]
        command: RetentionCommand,
    },
    /// Hold or release dispatch on a named task queue (issue #619).
    #[command(alias = "queues")]
    Queue {
        #[command(subcommand)]
        command: QueueCommand,
    },
    /// Hold or release dispatch for a single activity type (issue #807).
    #[command(alias = "activities")]
    Activity {
        #[command(subcommand)]
        command: ActivityCommand,
    },
    /// Inspect cluster-wide per-activity concurrency caps.
    Concurrency {
        #[command(subcommand)]
        command: ConcurrencyCommand,
    },
    /// Manage per-activity rate limits.
    #[command(alias = "rate-limits")]
    RateLimit {
        #[command(subcommand)]
        command: RateLimitCommand,
    },
    /// Manage workflow-start throttles (issue #607, TTL'd overrides added
    /// in issue #945).
    #[command(alias = "throttles")]
    Throttle {
        #[command(subcommand)]
        command: ThrottleCommand,
    },
    /// Manage batch operations.
    Batch {
        #[command(subcommand)]
        command: BatchCommand,
    },
    /// Browse the management API audit trail.
    Audit {
        #[command(subcommand)]
        command: AuditCommand,
    },
    /// Manage admission gates for incident-response halts (issue #377).
    #[command(alias = "gates")]
    Gate {
        #[command(subcommand)]
        command: GateCommand,
    },
    /// Manage scoped API tokens for the management API (issue #942).
    #[command(alias = "tokens")]
    Token {
        #[command(subcommand)]
        command: TokenCommand,
    },
    /// Report per-tenant/per-workflow usage for chargeback and capacity planning (issue #596).
    ///
    /// The historical companion to `harvest concurrency status`. Renders a
    /// table by default; pass --json for piping.
    Usage {
        /// Inclusive lower bound of the aggregation window: RFC 3339 or a
        /// relative duration like 24h.
        #[arg(long)]
        from: String,
        /// Inclusive upper bound of the aggregation window: RFC 3339 or a
        /// relative duration like 24h.
        #[arg(long)]
        to: String,
        /// Grouping dimension: `workflow_name` (default) or
        /// `search_attr:<key>` (e.g. `search_attr:tenant_id`).
        #[arg(long = "group-by")]
        group_by: Option<String>,
        /// Emit raw JSON instead of a table.
        #[arg(long)]
        json: bool,
    },
    /// Report recorded workflow version-gate usage.
    VersionUsage {
        /// Filter by registered workflow name.
        #[arg(long)]
        workflow_name: Option<String>,
        /// Filter by version-gate change id.
        #[arg(long)]
        change_id: Option<String>,
        /// Filter by recorded version.
        #[arg(long = "version", value_parser = clap::value_parser!(u32))]
        recorded_version: Option<u32>,
        /// Filter by execution state group.
        #[arg(long, value_enum)]
        state_group: Option<VersionUsageStateGroup>,
        /// Filter by shard id.
        #[arg(long)]
        shard_id: Option<i32>,
        /// Exit non-zero if any active execution still matches the filtered version gate.
        #[arg(long, requires = "change_id", requires = "recorded_version")]
        guard: bool,
    },
    /// Check whether a version-gate change id is safe to retire below a version threshold.
    ///
    /// Exits non-zero when `--check` is passed and any non-terminal execution still carries
    /// a recorded version below `--min-safe-version`, or when any shard is unavailable.
    #[command(alias = "version-gate-check")]
    VersionGateRetirement {
        /// Version-gate change id to inspect (required).
        #[arg(long)]
        change_id: String,
        /// Versions strictly below this value are considered old branches to retire.
        #[arg(long, value_parser = clap::value_parser!(u32))]
        min_safe_version: u32,
        /// Narrow results to this workflow name.
        #[arg(long)]
        workflow_name: Option<String>,
        /// Filter by execution state group.
        #[arg(long, value_enum)]
        state_group: Option<VersionUsageStateGroup>,
        /// Restrict inspection to one shard.
        #[arg(long)]
        shard_id: Option<i32>,
        /// Exit non-zero while any non-terminal execution still uses an old version,
        /// or while any shard is unavailable.
        #[arg(long)]
        check: bool,
    },
    /// Inspect workflow-type handler reachability for safe handler removal (issue #520).
    #[command(name = "workflow-types", alias = "workflow-type")]
    WorkflowTypes {
        #[command(subcommand)]
        command: WorkflowTypesCommand,
    },
    /// Open the TUI dashboard to monitor workflows.
    Tui,
    /// Inspect and drain worker fleet (issue #170).
    #[command(alias = "workers")]
    Worker {
        #[command(subcommand)]
        command: WorkerCommand,
    },
    /// Stream live workflow execution events.
    #[command(alias = "event")]
    Events {
        #[command(subcommand)]
        command: EventsCommand,
    },
    /// Start N workflow executions in one batched request (issue #357).
    ///
    /// Reads newline-delimited JSON (NDJSON) items from a file or inline JSON
    /// array and submits them as a single `POST /workflows/batch_start` call.
    ///
    /// Each NDJSON line must be a JSON object with at least a `workflow_name`
    /// key.  Optional keys: `workflow_id`, `input`, `search_attributes`,
    /// `idempotency_key`.
    ///
    /// Exits non-zero when `--atomic` is set and any item is rejected.
    #[command(name = "start-batch")]
    StartBatch {
        /// NDJSON file of workflow start items. Use `-` to read from stdin.
        ///
        /// Conflicts with `--items-json`.
        #[arg(long, value_name = "PATH", conflicts_with = "items_json")]
        file: Option<PathBuf>,
        /// Inline JSON array of workflow start items.
        ///
        /// Conflicts with `--file`.
        #[arg(long, conflicts_with = "file")]
        items_json: Option<String>,
        /// Require all-or-nothing semantics: if any item fails validation the
        /// entire batch is rejected with no executions inserted.
        #[arg(long, default_value_t = false)]
        atomic: bool,
    },
    /// Run a deploy-time replay canary over live executions.
    Canary {
        /// Maximum number of running workflow executions to sample.
        #[arg(long, default_value = "500")]
        sample_size: usize,
        /// Filter samples to a specific workflow type.
        #[arg(long)]
        workflow_name: Option<String>,
        /// Filter samples to a specific task queue.
        #[arg(long)]
        queue: Option<String>,
        /// Output raw JSON instead of the summary table.
        #[arg(long)]
        json: bool,
    },
    /// Manage build-routing policies and percentage ramps for safe rolling
    /// deploys (issue #171, issue #604).
    #[command(alias = "build-routing")]
    Build {
        #[command(subcommand)]
        command: BuildRoutingCommand,
    },
    /// Cross-region disaster-recovery operations: inspect the RPO, apply the
    /// failover fence, finish a promotion (issue #954).
    ///
    /// Talks to shard databases directly, never to the management API — during
    /// a regional failover the management API may be exactly what is down.
    /// See `docs/runbooks/cross-region-failover.md`.
    Dr {
        #[command(subcommand)]
        command: DrCommand,
    },

    /// Inspect and manage the opt-in partitioned `harvest_events` layout
    /// (issue #958).
    ///
    /// Talks to shard databases directly, never to the management API. The
    /// layout is a property of the schema of each shard. `enable`/`disable`
    /// are DDL that no HTTP surface should be able to trigger.
    Partition {
        #[command(subcommand)]
        command: PartitionCommand,
    },

    /// Verify that a restored backup/PITR snapshot is resumable (issue #943).
    ///
    /// Read-only against every supplied scratch database: each connection is
    /// pinned `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY`, so
    /// Postgres itself rejects any write. Never mutates the production
    /// database, never starts a worker, and never applies a reclaim -- the
    /// scanners' work is *reported*, not performed.
    ///
    /// Exit codes: `0` clean or resumable-with-reclaim; `1` incoherent (do not
    /// start workers); `2` undetermined (a shard was unreachable).
    Backup {
        #[command(subcommand)]
        command: BackupCommand,
    },

    /// Statically check source for non-determinism reachable from `#[workflow]`
    /// bodies, including one first-party helper hop (issue #778).
    ///
    /// Read-only source analysis: no database, no network. Exits `0` when there
    /// are no hard-blocker findings and `1` when any `Error`-severity finding is
    /// present. Warnings (DET005/DET009 and command-free DET010) never fail the
    /// build unless `--deny-warnings` is passed.
    #[command(name = "det-check")]
    DetCheck {
        /// Source paths (files or directories) to scan. Defaults to the current
        /// directory. Directories are scanned recursively; `target` and hidden
        /// directories are skipped.
        #[arg(value_name = "PATHS", default_value = ".")]
        paths: Vec<PathBuf>,
        /// Output format: human-readable `text` (default) or machine-readable
        /// `json` (a full `DetCheckReport` with findings and suppressions).
        #[arg(long, value_enum, default_value_t)]
        format: DetCheckFormat,
        /// Also fail (exit `1`) when any warning-severity finding is present.
        #[arg(long, default_value_t = false)]
        deny_warnings: bool,
        /// List every active `harvest-suppress` suppression with its reason and
        /// location, then exit `0` (audit mode).
        #[arg(long, default_value_t = false)]
        list_suppressions: bool,
    },

    /// Time-travel replay debugger for a recorded workflow history (issue #949).
    ///
    /// Read-only and entirely local: no HTTP, no database, no activity
    /// execution. Operates on the `HistorySnapshot` JSON written by
    /// `harvest history export`, so a production history is debugged offline.
    ///
    /// The shipped binary cannot link your `#[workflow]` handlers, so this
    /// command covers the handler-free surface: stepping, breakpoints,
    /// inspection, and diffing two fixture histories. For per-step pending
    /// commands and for diffing two workflow-code registrations, use
    /// `autumn_harvest::debugger::ReplayDebugger` from a test or binary in your
    /// own crate.
    Debug {
        #[command(subcommand)]
        command: DebugCommand,
    },

    /// Apply Harvest's schema migrations to a dedicated Harvest database
    /// (issue #1240).
    ///
    /// For `harvest.mode = "split"` / `"external"` deployments, where Harvest
    /// storage is a database Autumn has no handle on. An `AUTUMN_MIGRATE=1` run
    /// of the app reaches the application database only. Outside the `dev`
    /// profile, the plugin warns about pending Harvest migrations instead of
    /// applying them.
    ///
    /// Talks to Postgres directly, with no management API and no running app.
    /// It uses the same `__diesel_schema_migrations` ledger as Autumn and
    /// Diesel. So a migration is applied exactly once, whichever of them
    /// applies it. Under `embedded` mode run your app binary once with
    /// `AUTUMN_MIGRATE=1` instead. The two Harvest sets are Autumn's there.
    ///
    /// Harvest's own migrations are embedded in this binary. Sets that are not
    /// (the plugin's connector dead-letter table, an application's own) are
    /// applied by pointing `--include-dir` at their migration directories.
    Migrate {
        #[command(subcommand)]
        command: MigrateCommand,
    },

    /// Gate backward-incompatible workflow payload-schema changes (issue #794).
    ///
    /// Read-only file comparison: no database, no network.
    Schema {
        /// `check` (gate) or `update` (regenerate the baseline).
        #[command(subcommand)]
        command: SchemaCommand,
    },

    /// Scaffold a new, runnable autumn-harvest project (issue #692).
    ///
    /// Emits a complete crate. It holds a `Cargo.toml` with crates.io deps and
    /// the `db` feature, and a `#[workflow]`/`#[activity]` pair with
    /// `HarvestPlugin` wiring. It also holds a `compose.yaml` Postgres, an
    /// `autumn.toml`, and a README whose three-command path reaches one
    /// terminal execution.
    ///
    /// Pure local file generation: no database, no network. Everything is
    /// named after `<name>`, so no manual find-and-replace is necessary.
    New {
        /// Project name. Becomes the crate name, the workflow/activity function
        /// stems, and the activity queue. Must be a valid Cargo package name
        /// (letters/digits/`-`/`_`, starting with a letter).
        #[arg(value_name = "NAME")]
        name: String,
        /// Target directory (defaults to `./<name>`).
        #[arg(long)]
        path: Option<PathBuf>,
        /// Overwrite files in a non-empty target directory. Opt-in; never
        /// removes files it did not write (no `rm -rf`).
        #[arg(long, default_value_t = false)]
        force: bool,
        /// Template to emit. Currently only `minimal` ships.
        #[arg(long, value_enum, default_value_t)]
        template: ScaffoldTemplate,
    },
}

/// `harvest migrate` subcommands (issue #1240).
///
/// Both talk to Postgres directly and never to the management API. `status` is
/// strictly read-only and does not even create the migration ledger. It is
/// safe to point at a database you only inspect.
#[derive(Debug, Subcommand)]
pub enum MigrateCommand {
    /// Report applied and pending migrations without changing anything.
    ///
    /// Exits `0` normally, and `1` with `--check` when any target still has a
    /// pending migration (the deploy-gate form: run it before rolling
    /// replicas).
    ///
    /// Exits `2` with `--check` when nothing is pending but this CLI is older
    /// than the `autumn-harvest` in the nearest `Cargo.lock`. An older CLI does
    /// not know the newer migrations, so it cannot confirm the result.
    Status {
        /// Harvest database to inspect: the value of `harvest.database.url`.
        ///
        /// Repeat once per shard database for a multi-shard deployment; each
        /// one needs the full set.
        #[arg(
            long = "database-url",
            env = "HARVEST_DATABASE_URL",
            hide_env_values = true,
            value_name = "URL",
            required = true
        )]
        database_url: Vec<String>,
        /// Additional migration directory to include, e.g.
        /// `crates/autumn-harvest-plugin/migrations/harvest` for the connector
        /// dead-letter table. Repeatable; each is a directory of
        /// `<version>_<description>/up.sql` migrations.
        #[arg(long = "include-dir", value_name = "DIR")]
        include_dir: Vec<PathBuf>,
        /// Output format: human-readable `text` (default) or machine-readable
        /// `json`.
        #[arg(long, value_enum, default_value_t)]
        format: MigrateFormat,
        /// Exit non-zero while any target has a pending migration.
        #[arg(long, default_value_t = false)]
        check: bool,
    },
    /// Apply every pending migration, in version order.
    ///
    /// Each migration runs inside one transaction together with its ledger row.
    /// A failure leaves neither the schema change nor the record of it.
    ///
    /// One exception exists, and the report names it when it happens. A
    /// migration whose `metadata.toml` sets `run_in_transaction = false` has no
    /// transaction to roll back. (`CREATE INDEX CONCURRENTLY` requires that
    /// setting.) Each statement of it that already succeeded still stands.
    ///
    /// A failing target stops the run. The remaining targets are left
    /// untouched, not half-migrated behind a database that already failed.
    Run {
        /// Harvest database to migrate: the value of `harvest.database.url`.
        ///
        /// Repeat once per shard database for a multi-shard deployment; they
        /// are migrated in the order given.
        #[arg(
            long = "database-url",
            env = "HARVEST_DATABASE_URL",
            hide_env_values = true,
            value_name = "URL",
            required = true
        )]
        database_url: Vec<String>,
        /// Additional migration directory to include, e.g.
        /// `crates/autumn-harvest-plugin/migrations/harvest` for the connector
        /// dead-letter table. Repeatable; each is a directory of
        /// `<version>_<description>/up.sql` migrations.
        #[arg(long = "include-dir", value_name = "DIR")]
        include_dir: Vec<PathBuf>,
        /// Output format: human-readable `text` (default) or machine-readable
        /// `json`.
        #[arg(long, value_enum, default_value_t)]
        format: MigrateFormat,
        /// Report what would be applied and exit without applying it.
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
}

/// Workflow payload-schema contract subcommands (issue #794).
///
/// Both are pure local file comparison: no database, no network. `--current`
/// is the schema set your app publishes *right now*. Generate it with a
/// three-line binary in your own crate, the only place the registry is in
/// scope. Or pipe `GET /workflows/registered` straight in.
#[derive(Debug, Subcommand)]
pub enum SchemaCommand {
    /// Compare the current published schemas against the checked-in baseline
    /// and fail on any backward-incompatible change.
    ///
    /// Exits `0` when every delta is compatible, `1` when any delta is
    /// breaking from the replay-read perspective.
    Check {
        /// Checked-in baseline artifact.
        #[arg(long, value_name = "PATH", default_value = autumn_harvest::DEFAULT_SCHEMA_CONTRACT_PATH)]
        baseline: PathBuf,
        /// Currently published schemas: a generated contract, or a raw
        /// `GET /workflows/registered` response body.
        #[arg(long, value_name = "PATH")]
        current: PathBuf,
        /// Output format: human-readable `text` (default) or machine-readable
        /// `json` (per-type, per-field verdict and reason).
        #[arg(long, value_enum, default_value_t)]
        format: SchemaCheckFormat,
        /// Fail on ANY unabsorbed delta, not only a breaking one.
        ///
        /// Without this the artifact is allowed to lag. A compatible change
        /// passes and nobody regenerates it. The baseline then records what was
        /// deployed *some time ago*, but the gate reads it as what was deployed
        /// *last*. That gap round-trips. Add an enum variant (compatible, so
        /// nothing is absorbed), deploy, and record payloads that carry it. Then
        /// remove it again. The generated contract equals the stale baseline,
        /// but replay of the data of the intermediate release fails. Use it in
        /// CI. The fix is always `harvest schema update`.
        #[arg(long, default_value_t = false, conflicts_with = "acknowledged_in")]
        require_current: bool,
        /// Verify the ESCAPE HATCH instead of the artifact's freshness.
        ///
        /// Pass the artifact as it stands now, with `--baseline` pointing at the
        /// PREVIOUS revision of it (e.g. `git show <base>:<path>`). Every
        /// breaking delta must then be covered by an acknowledgement that is new
        /// in this artifact. This catches a baseline hand-edited to absorb a
        /// break silently. The ordinary check cannot see that, because the
        /// artifact and the generated contract already agree.
        ///
        /// Also enforces that the acknowledgement log is append-only. A record
        /// that the previous revision carried and this one does not is reported.
        /// Otherwise a retargeted record would read as fresh coverage.
        #[arg(long, value_name = "PATH")]
        acknowledged_in: Option<PathBuf>,
    },

    /// Regenerate the checked-in baseline from the current schemas.
    ///
    /// A breaking delta is **refused** unless `--acknowledge` records why it is
    /// safe. The justification is written into the artifact. So the
    /// acknowledgement is visible in the checked-in diff and never silent.
    Update {
        /// Baseline artifact to rewrite in place.
        #[arg(long, value_name = "PATH", default_value = autumn_harvest::DEFAULT_SCHEMA_CONTRACT_PATH)]
        baseline: PathBuf,
        /// Currently published schemas (see `check --current`).
        #[arg(long, value_name = "PATH")]
        current: PathBuf,
        /// Why each breaking change is safe (e.g. "in-flight runs drained;
        /// pinned by build routing #171"). Required when any delta is breaking.
        #[arg(long, value_name = "REASON")]
        acknowledge: Option<String>,
        /// Where the migration is written up — a changelog fragment, PR, or
        /// runbook. Recorded alongside the justification.
        #[arg(long, value_name = "REF")]
        recorded_in: Option<String>,
    },
}

/// Build-routing subcommands (issue #604).
#[derive(Debug, Subcommand)]
pub enum BuildRoutingCommand {
    /// Manage a queue's percentage build ramp.
    Ramp {
        #[command(subcommand)]
        command: RampCommand,
    },
}

/// Percentage build ramp subcommands (issue #604).
#[derive(Debug, Subcommand)]
pub enum RampCommand {
    /// Set (or update) a queue's percentage build ramp. Requires a base
    /// build policy to already exist for the queue.
    Set {
        /// Task queue to ramp.
        #[arg(long)]
        queue: String,
        /// Ramp target build ID.
        #[arg(long)]
        target_build_id: String,
        /// Percentage of new starts routed to the target build, 0..=100.
        #[arg(long, value_parser = clap::value_parser!(i32).range(0..=100))]
        percent: i32,
    },
    /// Show current build policies and ramp state for every queue.
    #[command(alias = "list", alias = "ls")]
    Show,
    /// Clear a queue's percentage build ramp, immediately stopping new
    /// starts from reaching the target build.
    Clear {
        /// Task queue whose ramp should be cleared.
        #[arg(long)]
        queue: String,
    },
}

/// Workflow-type reachability subcommands (issue #520).
#[derive(Debug, Subcommand)]
pub enum WorkflowTypesCommand {
    /// Report per-workflow-type handler reachability.
    ///
    /// Exits `2` when any workflow type is `orphaned`, so it can gate a deploy
    /// in CI. Orphaned means a non-terminal execution still depends on a
    /// handler this deployment no longer registers. It also exits `2` when the
    /// report is incomplete (a shard was unreachable).
    Reachability {
        /// Narrow the report to a single workflow type.
        #[arg(long = "type")]
        workflow_type: Option<String>,
        /// Output raw JSON instead of the summary table.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum HistoryCommand {
    /// Export one workflow execution history.
    Export {
        /// Workflow execution ID.
        execution_id: String,
        /// Payload policy. `full` emits sensitive replay fixtures; `redacted` is safer for sharing.
        #[arg(long, value_enum, default_value = "redacted")]
        payload_policy: HistoryExportPayloadPolicy,
        /// Maximum serialized export size in bytes.
        #[arg(long)]
        max_bytes: Option<usize>,
        /// Write the JSON export to a file instead of stdout.
        #[arg(long, value_name = "PATH")]
        output_file: Option<PathBuf>,
    },
    /// Export a bounded batch of workflow histories.
    ExportBatch {
        /// Filter by registered workflow name.
        #[arg(long)]
        workflow_name: Option<String>,
        /// Filter by execution state group.
        #[arg(long, value_enum)]
        state_group: Option<HistoryExportStateGroup>,
        /// Lower bound on latest history event time, RFC 3339.
        #[arg(long)]
        updated_after: Option<String>,
        /// Upper bound on latest history event time, RFC 3339.
        #[arg(long)]
        updated_before: Option<String>,
        /// Restrict inspection to one shard.
        #[arg(long)]
        shard_id: Option<i32>,
        /// Maximum histories to export.
        #[arg(long)]
        limit: Option<usize>,
        /// Payload policy. `full` emits sensitive replay fixtures; `redacted` is safer for sharing.
        #[arg(long, value_enum, default_value = "redacted")]
        payload_policy: HistoryExportPayloadPolicy,
        /// Maximum serialized size per exported history in bytes.
        #[arg(long)]
        max_bytes: Option<usize>,
        /// Write the JSON export to a file instead of stdout.
        #[arg(long, value_name = "PATH")]
        output_file: Option<PathBuf>,
    },
    /// Export a stratified sample of IN-FLIGHT histories as a replay bundle.
    ///
    /// Takes at most `--per-workflow` non-terminal executions per registered
    /// workflow type across every shard. Writes one JSON fixture per execution
    /// into `--output-dir`. A `harvest-sample-manifest.json` reports how many
    /// were sampled versus how many are actually in flight. Feed the directory
    /// to `WorkflowReplayer::replay_bundle` in CI. It blocks promotion of a
    /// build that would diverge on in-flight work (issue #798).
    ExportSample {
        /// Directory to write the replay bundle into. Created if absent.
        #[arg(long, value_name = "DIR")]
        output_dir: PathBuf,
        /// Maximum executions to sample per workflow type (clamped to 500).
        #[arg(long, default_value_t = autumn_harvest::replay_sample::DEFAULT_PER_WORKFLOW_SAMPLE)]
        per_workflow: usize,
        /// Non-terminal states to sample. Repeatable or comma-separated.
        /// Defaults to RUNNING,PAUSED. A terminal state is rejected.
        #[arg(long, value_name = "STATE")]
        states: Vec<String>,
        /// Restrict the sample to a single registered workflow type.
        #[arg(long)]
        workflow_name: Option<String>,
        /// Which end of each type's in-flight population to sample.
        #[arg(long, value_enum, default_value = "oldest")]
        order: HistorySampleOrder,
        /// Restrict inspection to one shard.
        #[arg(long)]
        shard_id: Option<i32>,
        /// Payload policy. `full` emits sensitive replay fixtures; `redacted` is safer for sharing.
        #[arg(long, value_enum, default_value = "redacted")]
        payload_policy: HistoryExportPayloadPolicy,
        /// Maximum serialized size per exported history in bytes.
        #[arg(long)]
        max_bytes: Option<usize>,
    },
}

/// Which end of each workflow type's in-flight population to sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum HistorySampleOrder {
    /// The longest-running in-flight executions — the ones most likely to span
    /// a code change, and therefore the highest-signal drift sample.
    Oldest,
    /// The most recently started in-flight executions.
    Newest,
}

impl HistorySampleOrder {
    pub const fn as_wire(self) -> &'static str {
        match self {
            Self::Oldest => "oldest",
            Self::Newest => "newest",
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum AuditCommand {
    /// List audit records, newest first.
    List {
        /// Filter by operator identity.
        #[arg(long)]
        actor: Option<String>,
        /// Filter by operation name (e.g. `workflow.start`, `dlq.replay`).
        #[arg(long)]
        operation: Option<String>,
        /// Filter by target type (e.g. `workflow`, `schedule`, `dead_letter`).
        #[arg(long)]
        target_type: Option<String>,
        /// Filter by target ID (execution ID, schedule name, DLQ entry ID, …).
        #[arg(long)]
        target_id: Option<String>,
        /// Filter by outcome: `succeeded` or `failed`.
        #[arg(long)]
        status: Option<String>,
        /// Lower bound (inclusive), RFC 3339 (e.g. `2026-01-01T00:00:00Z`).
        #[arg(long)]
        since: Option<String>,
        /// Upper bound (exclusive), RFC 3339.
        #[arg(long)]
        before: Option<String>,
        /// Row id tiebreaker for `--before` (issue #1408).
        ///
        /// Pass the prior page's last row id, alongside `--before`, to page
        /// past rows tied on that timestamp. Has no effect without
        /// `--before`.
        #[arg(long)]
        before_id: Option<String>,
        /// Maximum number of records to return [1–500].
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=500))]
        limit: Option<i64>,
    },
}

/// Admission gate subcommands (issue #377).
#[derive(Debug, Subcommand)]
pub enum GateCommand {
    /// Create an admission gate to halt new workflow starts.
    #[command(alias = "add")]
    Create {
        /// Scope: `fleet`, `workflow_name=<name>`, `queue=<name>`, `shard_id=<N>`, or `owner=<id>`.
        #[arg(long)]
        scope: String,
        /// Required human-readable reason included in blocked-caller errors and the audit log.
        #[arg(long)]
        reason: String,
        /// Optional extended message shown in the Vantage UI.
        #[arg(long)]
        message: Option<String>,
        /// ISO 8601 expiry timestamp after which the gate self-clears (e.g. 2026-06-06T12:00:00Z).
        #[arg(long)]
        expires_at: Option<String>,
    },
    /// List all active (non-lifted) admission gates.
    #[command(alias = "ls")]
    List,
    /// Lift (remove) an admission gate by ID.
    #[command(alias = "delete", alias = "rm", alias = "remove")]
    Lift {
        /// Gate ID (UUID) to lift.
        id: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum TokenCommand {
    /// Mint a scoped API token. The secret is returned exactly once.
    #[command(alias = "add")]
    Create {
        /// Human-readable label for the caller (CI job, dashboard, on-call, SDK).
        name: String,
        /// Verb-level scope: `read` (read-only routes), `mutate` (all but token
        /// mint and revoke) or `admin` (everything). Defaults to `read`.
        #[arg(long, default_value = "read")]
        scope: String,
        /// Optional RFC 3339 expiry after which the token is rejected 401.
        #[arg(long)]
        expires_at: Option<String>,
        /// Optional tenant claim (issue #1977). A tenant-bound token reaches
        /// only the runs of its tenant, through the tenant-scoped routes.
        #[arg(long)]
        tenant: Option<String>,
    },
    /// List all tokens as metadata (never the secret/hash).
    #[command(alias = "ls")]
    List,
    /// Revoke a token by ID (effective on the next request).
    #[command(alias = "delete", alias = "rm", alias = "remove")]
    Revoke {
        /// Token ID (UUID) to revoke.
        id: String,
    },
    /// Rotate a token: mint a replacement via the create route. Revoking the
    /// old token is a documented second step (`harvest token revoke <old-id>`).
    /// Minting needs an `admin` token (issue #1803).
    Rotate {
        /// The existing token ID being rotated out (used to name the replacement).
        old_id: String,
        /// Scope for the replacement token. Defaults to `read`.
        #[arg(long, default_value = "read")]
        scope: String,
        /// Optional RFC 3339 expiry for the replacement token.
        #[arg(long)]
        expires_at: Option<String>,
        /// Tenant claim of the replacement token (issue #1977). Rotation does
        /// not copy the old tenant. Pass it again, as `harvest token list`
        /// shows it, or the replacement is not tenant-bound.
        #[arg(long)]
        tenant: Option<String>,
    },
    /// Seed the FIRST token offline (issue #942). Prints a fresh secret ONCE
    /// and the exact `INSERT INTO harvest_api_tokens ...` SQL to run against
    /// your database. It makes no API call and no DB connection.
    ///
    /// Standalone (tokens-only) deployments use this to mint their first
    /// `admin` token. With tokens as the only auth, no admin caller exists
    /// yet to mint one via `POST /admin/tokens`. Run the printed SQL once. Your
    /// DB access is the trust anchor. Then mint every further token through the
    /// API. The printed SQL contains ONLY the hash. The secret is shown
    /// separately for you to store.
    Bootstrap {
        /// Human-readable label for the seed token.
        #[arg(long, default_value = "bootstrap")]
        name: String,
        /// Verb-level scope: `admin` (can mint further tokens via the API),
        /// `mutate` or `read`. Defaults to `admin` so the seed token can mint
        /// the rest (issue #1803).
        #[arg(long, default_value = "admin", value_parser = ["read", "mutate", "admin"])]
        scope: String,
        /// Optional RFC 3339 expiry after which the token is rejected 401.
        #[arg(long)]
        expires_at: Option<String>,
        /// Audit provenance recorded as `created_by`.
        #[arg(long, default_value = "bootstrap")]
        created_by: String,
        /// Optional tenant claim (issue #1977). A tenant-bound seed token
        /// cannot mint further tokens, so seed the first admin token without
        /// one.
        #[arg(long)]
        tenant: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ShardCommand {
    /// Migrate quiescent workflow executions from one shard to another (issue #964).
    ///
    /// Connects to the shard databases DIRECTLY, not through the management
    /// API. A rebalance is a two-database operation. The node that serves the
    /// API has no reason to hold a pool for both. Supply each shard with
    /// `--shard <ID>=<DSN>`.
    ///
    /// Always dry-run first. `--dry-run` walks the same code path up to the
    /// first write and reports exactly the population a real run would move.
    Rebalance {
        /// Shard to migrate executions OFF, as `<ID>=<DSN>`. Repeat for the
        /// target; both must be supplied.
        #[arg(long = "shard", value_name = "ID=DSN", required = true)]
        shards: Vec<String>,
        /// The shard id to migrate off.
        #[arg(long)]
        from: i32,
        /// The shard id to migrate to.
        #[arg(long)]
        to: i32,
        /// Maximum executions to move in this run.
        #[arg(long, default_value_t = 50)]
        limit: usize,
        /// Report what would move without writing anything.
        #[arg(long)]
        dry_run: bool,
        /// Resume a prior call's candidate scan past this cursor (issue
        /// #1317), instead of always starting at the shard's oldest
        /// `RUNNING` row. Copy both fields verbatim from a prior report's
        /// `next_scan_cursor`. Without this, a shard whose oldest rows are
        /// permanently blocked (an active session, a parked child) makes
        /// every repeated call re-examine the same rows forever.
        #[arg(long, requires = "after_execution_id", value_parser = autumn_harvest::time::parse::relaxed)]
        after_created_at: Option<jiff::Timestamp>,
        /// See `--after-created-at`; both must be supplied together.
        #[arg(long, requires = "after_created_at")]
        after_execution_id: Option<autumn_harvest::uuid::Uuid>,
        /// The DR generation that holds write authority (issue #1823).
        ///
        /// Required on a shard database that carries a DR marker. Read it
        /// from `harvest dr status` against the promoted primary. `N` applies
        /// to every shard. `<ID>=<N>` applies to one shard and overrides `N`.
        /// Repeat it once per shard. The command refuses a shard at any other
        /// generation, so a stale DSN to a demoted primary writes nothing.
        #[arg(long = "expect-generation", value_name = "[ID=]N", value_parser = parse_expect_generation)]
        expect_generation: Vec<ExpectGeneration>,
        /// Print the raw JSON report instead of a human table.
        #[arg(long)]
        json: bool,
    },
    /// Drive any migration left unfinished by a crash forward one step (issue #964).
    ///
    /// Idempotent and safe to re-run. A migration killed after its cutover is
    /// completed. One killed before the cutover is either finished or cleanly
    /// abandoned. That depends on whether the source woke up in the meantime.
    RebalanceResume {
        /// Shard databases, as `<ID>=<DSN>`. Supply every shard any unfinished
        /// migration touches.
        #[arg(long = "shard", value_name = "ID=DSN", required = true)]
        shards: Vec<String>,
        /// The shard whose migration records to drive.
        #[arg(long)]
        from: i32,
        /// Maximum records to advance in this run.
        #[arg(long, default_value_t = 100)]
        limit: i64,
        /// The DR generation that holds write authority (issue #1823).
        ///
        /// Required on a shard database that carries a DR marker. Read it
        /// from `harvest dr status` against the promoted primary. `N` applies
        /// to every shard. `<ID>=<N>` applies to one shard and overrides `N`.
        /// Repeat it once per shard. The command refuses a shard at any other
        /// generation, so a stale DSN to a demoted primary writes nothing.
        #[arg(long = "expect-generation", value_name = "[ID=]N", value_parser = parse_expect_generation)]
        expect_generation: Vec<ExpectGeneration>,
        /// Print the raw JSON report instead of a human table.
        #[arg(long)]
        json: bool,
    },
    /// Release a rebalanced source seal's business key once its live copy
    /// has finished (issue #1317).
    ///
    /// Without this, `migrated_run_terminal_at` is never populated in a
    /// deployment that does not run its own maintenance driver. A finished
    /// migration then keeps blocking a same-key restart forever. Safe
    /// to run on a schedule: idempotent, and a no-op once every eligible
    /// seal on the shard is already marked.
    ReconcileMigratedSeals {
        /// Shard databases, as `<ID>=<DSN>`. Supply the shard whose seals to
        /// reconcile, plus every shard any of those seals' live copies (or
        /// forwarding chains) may currently reside on.
        #[arg(long = "shard", value_name = "ID=DSN", required = true)]
        shards: Vec<String>,
        /// The shard whose `MIGRATED` seals to sweep.
        #[arg(long)]
        from: i32,
        /// Maximum seals to examine in this run.
        #[arg(long, default_value_t = 100)]
        limit: i64,
        /// Resume a prior call's scan past this cursor (issue #1317 review),
        /// instead of always starting at the shard's oldest seal. Without
        /// this, a shard whose oldest seals are permanently still-live or
        /// unreachable makes every repeated call re-examine the same rows
        /// forever. Copy both fields verbatim from a prior run's resume hint.
        #[arg(long, requires = "after_execution_id", value_parser = autumn_harvest::time::parse::relaxed)]
        after_migrated_at: Option<jiff::Timestamp>,
        /// See `--after-migrated-at`; both must be supplied together.
        #[arg(long, requires = "after_migrated_at")]
        after_execution_id: Option<autumn_harvest::uuid::Uuid>,
        /// The DR generation that holds write authority (issue #1823).
        ///
        /// Required on a shard database that carries a DR marker. Read it
        /// from `harvest dr status` against the promoted primary. `N` applies
        /// to every shard. `<ID>=<N>` applies to one shard and overrides `N`.
        /// Repeat it once per shard. The command refuses a shard at any other
        /// generation, so a stale DSN to a demoted primary writes nothing.
        #[arg(long = "expect-generation", value_name = "[ID=]N", value_parser = parse_expect_generation)]
        expect_generation: Vec<ExpectGeneration>,
        /// Print the raw JSON count instead of a human summary.
        #[arg(long)]
        json: bool,
    },
    /// Show per-shard readiness and rollout blockers.
    Health {
        /// Evaluate this readable shard as a promotion candidate.
        #[arg(long)]
        candidate_shard: Option<i32>,
        /// Deprecated compatibility flag; shard health gates writable shards by default.
        #[arg(long)]
        fail_on_unready: bool,
    },
}
