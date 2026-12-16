//! Subcommand trees for schedules, queues, activities, limits, batches, dead letters and workers.

use super::admin_requests::parse_fairness_weight;
use clap::Subcommand;
use std::path::PathBuf;

#[derive(Debug, Subcommand)]
pub enum OverridesCommand {
    /// List every operator override, with its actor, reason and time.
    List,
}

#[derive(Debug, Subcommand)]
pub enum ScheduleCommand {
    /// List all schedules (DAG and workflow), tagged with kind.
    List,
    /// Create or update a workflow schedule.
    CreateWorkflow {
        /// Registered workflow name to schedule.
        #[arg(long)]
        name: String,
        /// Cron expression (e.g. `"0 3 * * *"`) or `"interval:<secs>"`.
        #[arg(long)]
        cron: String,
        /// Inline JSON input passed to each scheduled run.
        #[arg(long, value_name = "JSON", conflicts_with = "input_file")]
        input_json: Option<String>,
        /// File containing JSON input. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "input_json")]
        input_file: Option<PathBuf>,
        /// Maximum concurrent in-flight runs (default: 1).
        #[arg(long, default_value_t = 1)]
        max_active_runs: u32,
        /// Backfill missed runs when the scheduler was down.
        #[arg(long)]
        catchup: bool,
        /// Create the schedule in a paused state.
        #[arg(long)]
        paused: bool,
        /// Jitter window in seconds. 0 disables jitter. If you omit it, a cron
        /// with no seconds field gets 10 seconds (issue #1792).
        #[arg(long)]
        jitter_secs: Option<u64>,
    },
    /// Edit an existing schedule in place — partial update, `schedule_id` preserved (issue #771).
    Update {
        /// Schedule row ID (UUID).
        id: String,
        /// New cron expression (e.g. `"0 3 * * *"`).
        #[arg(long, conflicts_with_all = ["interval_secs", "manual"])]
        cron: Option<String>,
        /// New interval in seconds.
        #[arg(long, conflicts_with_all = ["cron", "manual"])]
        interval_secs: Option<u64>,
        /// Switch the schedule to manual-only firing.
        #[arg(long, conflicts_with_all = ["cron", "interval_secs"])]
        manual: bool,
        /// New IANA timezone for the cron expression (e.g. `"America/New_York"`).
        #[arg(long)]
        tz: Option<String>,
        /// New inline JSON input passed to each scheduled run. Any non-null
        /// JSON value; a literal `null` leaves the stored input unchanged
        /// (null is the one JSON value that cannot be set as the input).
        #[arg(long, value_name = "JSON")]
        input_json: Option<String>,
        /// New task queue name for scheduled runs.
        #[arg(long)]
        queue: Option<String>,
        /// New overlap policy: skip, `buffer_one`, `buffer_all`, `cancel_other`, `terminate_other`,
        /// `allow_all`.
        #[arg(long)]
        overlap_policy: Option<String>,
        /// New maximum buffered slots under `buffer_all`.
        #[arg(long)]
        buffer_all_max: Option<u32>,
        /// New catchup policy: `skip_all`, `most_recent`, window, unbounded.
        #[arg(long)]
        catchup_policy: Option<String>,
        /// Window length in seconds for `catchup_policy` = window.
        #[arg(long)]
        catchup_window_secs: Option<i64>,
        /// New jitter window in seconds (0 disables jitter).
        #[arg(long)]
        jitter_secs: Option<u64>,
        /// New maximum concurrent in-flight runs.
        #[arg(long)]
        max_active_runs: Option<u32>,
        /// Attach a named calendar.
        #[arg(long, conflicts_with = "clear_calendar")]
        calendar: Option<String>,
        /// Detach the calendar (sends an explicit JSON null).
        #[arg(long)]
        clear_calendar: bool,
        /// New absolute UTC cutoff, RFC 3339 (e.g. 2030-01-01T00:00:00Z).
        #[arg(long, conflicts_with = "clear_end_at")]
        end_at: Option<String>,
        /// Remove the `end_at` cutoff (sends an explicit JSON null).
        #[arg(long)]
        clear_end_at: bool,
        /// New total run budget.
        #[arg(long, conflicts_with = "clear_max_runs")]
        max_runs: Option<u32>,
        /// Remove the run budget (sends an explicit JSON null).
        #[arg(long)]
        clear_max_runs: bool,
    },
    /// Backfill missed scheduled runs over an explicit time window.
    Backfill {
        /// Schedule row ID (UUID).
        id: String,
        /// Start of the backfill window, RFC 3339 (e.g. 2026-04-01T00:00:00Z). Required.
        #[arg(long, required = true)]
        from: String,
        /// End of the backfill window, RFC 3339 (e.g. 2026-04-08T00:00:00Z). Required.
        #[arg(long, required = true)]
        to: String,
        /// Preview planned timestamps without dispatching any runs.
        #[arg(long)]
        dry_run: bool,
        /// Maximum number of timestamps to plan (default: server-side limit of 1000).
        #[arg(long)]
        max_count: Option<u64>,
        /// Backfill even if the schedule is currently paused.
        #[arg(long)]
        include_paused: bool,
    },
    /// Pause a schedule (works for both DAG and workflow schedules).
    Pause {
        /// Schedule row ID (UUID).
        id: String,
    },
    /// Resume a paused schedule.
    Resume {
        /// Schedule row ID (UUID).
        id: String,
    },
    /// Delete a schedule.
    Delete {
        /// Schedule row ID (UUID).
        id: String,
    },
    /// Trigger an immediate one-off run of a schedule.
    TriggerNow {
        /// Schedule row ID (UUID).
        id: String,
        /// Optional free-text reason recorded in the audit trail.
        #[arg(long)]
        reason: Option<String>,
        /// Force-trigger even if the schedule is currently paused.
        #[arg(long)]
        force: bool,
    },
    /// List the runs a schedule launched, newest-first, with terminal outcomes.
    Runs {
        /// Schedule row ID (UUID).
        id: String,
        /// Filter by execution state (repeatable), e.g. --state FAILED --state `TIMED_OUT`.
        #[arg(long = "state")]
        state: Vec<String>,
        /// Filter by dispatch origin (repeatable): scheduled, backfill, `manual_trigger`.
        #[arg(long = "origin")]
        origin: Vec<String>,
        /// Only runs started at/after this RFC 3339 time or relative duration (e.g. 24h).
        #[arg(long)]
        since: Option<String>,
        /// Only runs started before this RFC 3339 time or relative duration.
        #[arg(long)]
        until: Option<String>,
        /// Maximum runs to return (default 20, clamped 1-200).
        #[arg(long)]
        limit: Option<u32>,
        /// Opaque keyset cursor from a prior response's `next_cursor`.
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Find the moments when many schedules start runs together.
    ///
    /// The forecast walks each active cron schedule over the window. It applies
    /// the jitter of each schedule, and groups the fires into buckets.
    Herd {
        /// Start of the window, RFC 3339 (default: now).
        #[arg(long)]
        from: Option<String>,
        /// Length of the window in hours (default 24, at most 744).
        #[arg(long)]
        hours: Option<u32>,
        /// Bucket width in seconds (default 60, at most 86400).
        #[arg(long)]
        bucket_secs: Option<u64>,
        /// Fewest schedules in one bucket that count as a herd (default 2).
        #[arg(long)]
        min_herd: Option<usize>,
        /// Most herds to list (default 50, at most 500).
        #[arg(long)]
        limit: Option<usize>,
    },
}

#[derive(Debug, Subcommand)]
pub enum RetentionCommand {
    /// Show retention config and last tick results.
    Status,
    /// Trigger a retention tick immediately.
    RunNow,
}

#[derive(Debug, Subcommand)]
pub enum ConcurrencyCommand {
    /// Show per-key concurrency stats: cap, in-flight, and pending counts.
    Status,
}

/// Task-queue pause/resume (issue #619): hold dispatch on a whole queue while a
/// downstream dependency is down, then thaw it.
///
/// A pause never fails, retries, or dead-letters work. Held tasks stay
/// `PENDING` and become claimable again the instant the queue is resumed. The
/// time they spent held is credited back. So the thaw does not retroactively
/// schedule-to-start-time-out the backlog.
#[derive(Debug, Subcommand)]
pub enum QueueCommand {
    /// Hold dispatch on a task queue.
    Pause {
        /// Task queue name.
        queue_name: String,
        /// Why the queue is being held (recorded on the pause row, surfaced by
        /// `harvest queue list-paused` and the Vantage Workers page).
        #[arg(long)]
        reason: String,
        /// Restrict the hold to one shard. Omit for a fleet-wide pause (the
        /// default).
        #[arg(long)]
        shard_id: Option<i32>,
    },
    /// Release a held task queue; held tasks become immediately claimable.
    Resume {
        /// Task queue name.
        queue_name: String,
        /// Restrict the release to one shard. Omit for fleet-wide (the default).
        #[arg(long)]
        shard_id: Option<i32>,
    },
    /// List every currently-paused queue with its reason and held-task count.
    #[command(alias = "list", alias = "status")]
    ListPaused,
    /// Report task queues with pending work but zero live workers polling
    /// them (issue #774).
    ///
    /// Exits `2` when any queue is uncovered, or when the report is
    /// incomplete (a shard was unreachable). So it can gate a deploy or
    /// migration in CI.
    Coverage {
        /// Narrow the report to a single queue name.
        #[arg(long = "queue")]
        queue_name: Option<String>,
        /// Output raw JSON instead of the summary table.
        #[arg(long)]
        json: bool,
        /// Also exit `2` when a declared queue has no live poller, with or
        /// without pending work (issue #2479).
        #[arg(long)]
        strict: bool,
    },
    /// Show, set, or clear fairness key weights in a queue (issue #1976).
    #[command(subcommand)]
    Fairness(FairnessCommand),
}

/// Fairness key weights within one queue (issue #1976).
///
/// A key with weight `w` gets `w` claims for each claim of a key with weight
/// `1`, while both have work. A key with no override has weight `1`. A change
/// applies at the next claim of the key. No worker restart is needed.
#[derive(Debug, Subcommand)]
pub enum FairnessCommand {
    /// Show the weight overrides and the claim state of each key.
    Show {
        /// Task queue name.
        queue_name: String,
    },
    /// Set the weight of one fairness key.
    Set {
        /// Task queue name.
        queue_name: String,
        /// Fairness key, matched exactly.
        fairness_key: String,
        /// The weight, from 0.001 to 1000.
        #[arg(long, value_parser = parse_fairness_weight)]
        weight: f64,
    },
    /// Clear the weight of one fairness key. The key goes back to weight 1.
    Clear {
        /// Task queue name.
        queue_name: String,
        /// Fairness key, matched exactly.
        fairness_key: String,
    },
}

/// Per-activity-type pause/resume (issue #807): the surgical sibling of the
/// queue pause above.
///
/// Hold dispatch for ONE activity type while a scoped downstream dependency is
/// down. Every other activity type on the same queue keeps flowing. Held
/// tasks stay `PENDING`, never failed, retried, or dead-lettered. An
/// already-running attempt finishes naturally. On resume the time each task
/// spent held is credited back to its `scheduled_at`. So the thaw does not
/// retroactively schedule-to-start-time-out the backlog.
///
/// Use `harvest queue pause` instead when the WHOLE queue must stop. For many
/// affected activity types on one queue, one queue hold is easier to remember
/// to release than N activity holds.
#[derive(Debug, Subcommand)]
pub enum ActivityCommand {
    /// Hold dispatch for one activity type, fleet-wide.
    Pause {
        /// Activity type name, matched exactly (no trimming).
        activity_name: String,
        /// Why the activity is being held. Recorded on the pause row, surfaced
        /// by `harvest activity list`, and carried into the audit trail. Resume
        /// deletes the row, so the audit trail is the only permanent home.
        #[arg(long)]
        reason: Option<String>,
        /// Operator identity to record as `paused_by`. A LABEL for attribution,
        /// not authentication: the audit row always carries the authenticated
        /// actor, so this can never rewrite the security trail.
        #[arg(long)]
        actor: Option<String>,
    },
    /// Release a held activity type; held tasks become immediately claimable.
    Resume {
        /// Activity type name, matched exactly (no trimming).
        activity_name: String,
    },
    /// List registered activity types with their pause state and held backlog.
    ///
    /// Driven by the registered catalogue, not the pause table, so a healthy
    /// activity is listed with `paused: false`. This surface answers "is
    /// `charge_card` held?" during an incident. A paused-but-unregistered
    /// activity is listed too, flagged `registered: false`. So a mistyped hold
    /// can never become invisible here.
    #[command(alias = "list-paused", alias = "status")]
    List {
        /// Print the raw JSON body instead of the human-readable table.
        #[arg(long)]
        json: bool,
    },
    /// Show one activity type's pause state.
    ///
    /// Exits non-zero when the name is neither registered nor paused anywhere
    /// the read could reach (HTTP 404).
    Get {
        /// Activity type name, matched exactly (no trimming).
        activity_name: String,
    },
}

/// Per-execution legal hold (issue #747): exempt an execution's history from
/// retention deletion and PII erasure until released or auto-expired.
#[derive(Debug, Subcommand)]
pub enum LegalHoldCommand {
    /// Place (or refresh) a legal hold on an execution.
    Set {
        /// Workflow execution ID.
        execution_id: String,
        /// Justification for the hold (recorded in the audit trail and
        /// `legal_hold_reason`).
        #[arg(long)]
        reason: String,
        /// Optional RFC3339 auto-expiry (e.g. `2027-01-01T00:00:00Z`). Omit for
        /// an indefinite hold.
        #[arg(long)]
        until: Option<String>,
    },
    /// Release a legal hold on an execution.
    Release {
        /// Workflow execution ID.
        execution_id: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum RateLimitCommand {
    /// Show all active per-activity rate limit token buckets and refill rates.
    Status,
    /// Insert or dynamically override a rate limit configuration.
    Set {
        /// Opaque rate limit identifier key.
        key: String,
        /// Rate at which tokens are added to the bucket per second.
        #[arg(long)]
        refill_rate: f64,
        /// Maximum capacity of the token bucket.
        #[arg(long)]
        burst: f64,
    },
    /// Set (or replace) a TTL'd runtime pacing override on top of a
    /// declared per-activity rate limit (issue #945).
    ///
    /// Takes effect on the existing token-consumption path immediately,
    /// with no worker restart. At the TTL it self-expires and reverts to the
    /// declared baseline, with no further operator action. Each call fully
    /// replaces the whole override.
    Override {
        /// Name of a registered activity that declares a static
        /// (non-dynamic) rate limit.
        activity_name: String,
        /// Overridden token refill rate per second. At least one of
        /// --refill-rate/--burst must be set.
        #[arg(long)]
        refill_rate: Option<f64>,
        /// Overridden token bucket burst capacity. At least one of
        /// --refill-rate/--burst must be set.
        #[arg(long)]
        burst: Option<f64>,
        /// Seconds until the override self-expires and the declared
        /// baseline resumes. Must be greater than zero and not exceed the
        /// server-side cap (24h).
        #[arg(long)]
        ttl_secs: u64,
    },
    /// Clear a TTL'd runtime pacing override before its TTL elapses,
    /// immediately reverting to the declared baseline with no worker
    /// restart (issue #945).
    Clear {
        /// Name of a registered activity whose pacing override should be
        /// cleared.
        activity_name: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum ThrottleCommand {
    /// Show the per-(`workflow_name`, `throttle_key`) deferred-start
    /// backlog across all shards, including any active TTL'd pacing
    /// override (issue #607, issue #945).
    Status,
    /// Set (or replace) a TTL'd runtime pacing override on top of a
    /// declared workflow-start throttle (issue #945, extends issue #607).
    ///
    /// Takes effect on the existing token-consumption path immediately,
    /// with no worker restart. At the TTL it self-expires and reverts to the
    /// declared baseline, with no further operator action. Each call fully
    /// replaces the whole override.
    Override {
        /// Name of a registered workflow that declares a static
        /// (non-dynamic) start throttle.
        workflow_name: String,
        /// Overridden token refill rate per second. At least one of
        /// --refill-per-sec/--burst must be set.
        #[arg(long)]
        refill_per_sec: Option<f64>,
        /// Overridden token bucket burst capacity. At least one of
        /// --refill-per-sec/--burst must be set.
        #[arg(long)]
        burst: Option<f64>,
        /// Seconds until the override self-expires and the declared
        /// baseline resumes. Must be greater than zero and not exceed the
        /// server-side cap (24h).
        #[arg(long)]
        ttl_secs: u64,
    },
    /// Clear a TTL'd runtime pacing override before its TTL elapses,
    /// immediately reverting to the declared baseline with no worker
    /// restart (issue #945).
    Clear {
        /// Name of a registered workflow whose pacing override should be
        /// cleared.
        workflow_name: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum BatchCommand {
    /// List batch operations.
    List {
        /// Maximum number of rows to return.
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=200))]
        limit: Option<i64>,
    },
    /// Get details of a batch operation.
    Get {
        /// Batch operation ID.
        batch_job_id: String,
    },
    /// Submit a new batch operation.
    Submit {
        /// Action to perform: Cancel, Terminate, or Signal.
        #[arg(value_parser = clap::builder::PossibleValuesParser::new(["Cancel", "Terminate", "Signal"]))]
        action: String,
        /// Inline JSON filter definition.
        #[arg(long, conflicts_with = "filter_file")]
        filter_json: Option<String>,
        /// File containing JSON filter definition. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "filter_json")]
        filter_file: Option<PathBuf>,
        /// Name of the signal (required for action Signal unless --dry-run).
        ///
        /// Enforced manually in `batch_request` (not via `required_if_eq`) so a
        /// `Signal --dry-run` preview — which reports blast radius, not signal
        /// validity — can omit it (issue #769).
        #[arg(long)]
        signal_name: Option<String>,
        /// Inline JSON signal payload.
        #[arg(long, conflicts_with = "signal_payload_file")]
        signal_payload_json: Option<String>,
        /// File containing JSON signal payload. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "signal_payload_json")]
        signal_payload_file: Option<PathBuf>,
        /// Preview the blast radius (count + sample) without submitting a job.
        #[arg(long)]
        dry_run: bool,
        /// With --dry-run, print the raw JSON preview instead of a table.
        #[arg(long, requires = "dry_run")]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum DeadLetterCommand {
    /// List dead-lettered tasks.
    List {
        /// Maximum number of rows to return.
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=200))]
        limit: Option<i64>,
    },
    /// Replay a single dead-lettered task by ID.
    Replay {
        /// Dead-letter row ID.
        dead_letter_id: String,
    },
    /// Bulk-replay dead-lettered tasks matching a filter.
    ///
    /// At least one filter criterion must be provided. Use --dry-run to preview
    /// matching rows without performing any writes.
    ///
    /// Clone-class note: the eleven-field filter list below (`activity_name`
    /// through `dry_run`) repeats verbatim in
    /// [`DeadLetterCommand::BulkDiscard`]. jscpd (min-tokens 50) pairs the
    /// two at 173 tokens, 35 lines. Apply any filter-field change to both
    /// variants.
    ///
    /// Two instances only. This session's git history is shallow (50
    /// commits), so no co-change or missed-fix evidence is available. The
    /// merge-evidence bar (rule of three, or a missed-fix) is not met, so
    /// the duplication stays. `dead_letter_request` already shares the
    /// downstream mapping through `build_bulk_dlq_body`; only this field
    /// declaration list is unmerged. Re-run jscpd before retrying, so a
    /// missed-fix or a third instance is not missed.
    BulkReplay {
        /// Exact match on activity name.
        #[arg(long)]
        activity_name: Option<String>,
        /// Exact match on workflow name.
        #[arg(long)]
        workflow_name: Option<String>,
        /// Exact match on task queue name (e.g. to reproduce a queue-scoped facet).
        #[arg(long)]
        queue_name: Option<String>,
        /// Only include entries with at least this many attempts.
        #[arg(long)]
        min_attempts: Option<i32>,
        /// Inclusive lower bound on `failed_at` (RFC 3339, e.g. `2026-04-27T12:30:00Z`).
        #[arg(long)]
        failed_after: Option<String>,
        /// Exclusive upper bound on `failed_at` (RFC 3339).
        #[arg(long)]
        failed_before: Option<String>,
        /// Filter by derived error class (exact, `PascalCase`; e.g. `CircuitOpen`,
        /// `PoisonPill`, `HandlerPanic`). Matching is exact-equality, not case-folded.
        #[arg(long)]
        error_class: Option<String>,
        /// Filter by derived DLQ reason class (exact, `snake_case`; e.g.
        /// `poison_pill`, `workflow_task_timeout`, `history_cap_exceeded`,
        /// `history_bytes_cap_exceeded`, `retry_exhaustion`). Exact-equality.
        #[arg(long)]
        dlq_reason: Option<String>,
        /// Filter by derived failure signature (exact match on the normalized
        /// first line of the error).
        #[arg(long)]
        failure_signature: Option<String>,
        /// Maximum rows to act on per call (default 100, max 1000).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=1000))]
        limit: Option<u32>,
        /// Preview matching rows without performing any writes.
        #[arg(long)]
        dry_run: bool,
        /// Spread the replayed tasks over this many seconds (issue #1832).
        /// 0 makes every task due at once. Default: 60 s for 1000 rows,
        /// scaled down for fewer rows. Maximum: 3600.
        #[arg(long, value_parser = clap::value_parser!(u64).range(0..=3600))]
        spread_secs: Option<u64>,
    },
    /// Aggregate dead-lettered tasks by dimension for fast root-cause triage.
    ///
    /// Groups the DLQ by one or more dimensions and reports per-group counts
    /// with representative sample IDs, merged across shards. Renders a table by
    /// default; pass --json for piping.
    #[command(alias = "summary")]
    Aggregate {
        /// Grouping dimensions (comma-separated or repeated). Supported:
        /// `workflow_name`, `activity_name`, `queue_name`, `task_type`,
        /// `time_bucket`, `failure_signature`, `dlq_reason`, `error_class`.
        /// Order builds a hierarchical key.
        #[arg(long = "group-by", value_delimiter = ',', required = true)]
        group_by: Vec<String>,
        /// Granularity for the `time_bucket` dimension: hour (default) or day.
        #[arg(long)]
        time_bucket: Option<String>,
        /// Filter by workflow name (applied before grouping).
        #[arg(long)]
        workflow_name: Option<String>,
        /// Filter by activity name.
        #[arg(long)]
        activity_name: Option<String>,
        /// Filter by queue name.
        #[arg(long)]
        queue_name: Option<String>,
        /// Inclusive lower bound on `failed_at`: RFC 3339 or relative (e.g. `24h`).
        #[arg(long)]
        since: Option<String>,
        /// Exclusive upper bound on `failed_at`: RFC 3339 or relative.
        #[arg(long)]
        until: Option<String>,
        /// Only include entries with at least this many attempts.
        #[arg(long)]
        min_attempts: Option<i32>,
        /// Cap on returned groups [1–500] (default 50). Long tail rolls into `_other`.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=500))]
        limit_groups: Option<u32>,
        /// Representative sample IDs per group [0–10] (default 3).
        #[arg(long, value_parser = clap::value_parser!(u32).range(0..=10))]
        samples_per_group: Option<u32>,
        /// Print the raw JSON API payload instead of a table.
        #[arg(long)]
        json: bool,
    },
    /// Bulk-discard dead-lettered tasks matching a filter (delete without replay).
    ///
    /// At least one filter criterion must be provided. Use --dry-run to preview
    /// matching rows without performing any deletes.
    ///
    /// Clone-class note: the eleven-field filter list below repeats verbatim
    /// in [`DeadLetterCommand::BulkReplay`]. Two instances only, so the
    /// merge-evidence bar is not met. See the note on
    /// [`DeadLetterCommand::BulkReplay`].
    BulkDiscard {
        /// Exact match on activity name.
        #[arg(long)]
        activity_name: Option<String>,
        /// Exact match on workflow name.
        #[arg(long)]
        workflow_name: Option<String>,
        /// Exact match on task queue name (e.g. to reproduce a queue-scoped facet).
        #[arg(long)]
        queue_name: Option<String>,
        /// Only include entries with at least this many attempts.
        #[arg(long)]
        min_attempts: Option<i32>,
        /// Inclusive lower bound on `failed_at` (RFC 3339, e.g. `2026-04-27T12:30:00Z`).
        #[arg(long)]
        failed_after: Option<String>,
        /// Exclusive upper bound on `failed_at` (RFC 3339).
        #[arg(long)]
        failed_before: Option<String>,
        /// Filter by derived error class (exact, `PascalCase`; e.g. `CircuitOpen`,
        /// `PoisonPill`, `HandlerPanic`). Matching is exact-equality, not case-folded.
        #[arg(long)]
        error_class: Option<String>,
        /// Filter by derived DLQ reason class (exact, `snake_case`; e.g.
        /// `poison_pill`, `workflow_task_timeout`, `history_cap_exceeded`,
        /// `history_bytes_cap_exceeded`, `retry_exhaustion`). Exact-equality.
        #[arg(long)]
        dlq_reason: Option<String>,
        /// Filter by derived failure signature (exact match on the normalized
        /// first line of the error).
        #[arg(long)]
        failure_signature: Option<String>,
        /// Maximum rows to act on per call (default 100, max 1000).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=1000))]
        limit: Option<u32>,
        /// Preview matching rows without performing any deletes.
        #[arg(long)]
        dry_run: bool,
    },
    /// Redrive (re-enqueue) dead-lettered tasks matching a filter after a fix.
    ///
    /// Re-enqueues matching entries with a fresh retry budget, reactivating any
    /// owning execution that was sealed FAILED so it resumes from existing
    /// history. Idempotent: redriving an already-redriven entry is a no-op
    /// reported as `skipped`. At least one filter criterion must be provided;
    /// use --dry-run to preview without writing.
    Redrive {
        /// Exact match on the original task queue name.
        #[arg(long)]
        queue: Option<String>,
        /// Exact match on the owning execution's workflow name.
        #[arg(long)]
        workflow_name: Option<String>,
        /// Inclusive lower bound on `failed_at` (RFC 3339, e.g. `2026-04-27T12:30:00Z`).
        #[arg(long)]
        dead_lettered_after: Option<String>,
        /// Exclusive upper bound on `failed_at` (RFC 3339).
        #[arg(long)]
        dead_lettered_before: Option<String>,
        /// Case-insensitive substring match on the dead-letter error text.
        #[arg(long)]
        error_contains: Option<String>,
        /// Explicit dead-letter IDs to redrive (comma-separated or repeated).
        #[arg(long = "dead-letter-id", value_delimiter = ',')]
        dead_letter_ids: Vec<String>,
        /// Maximum rows to redrive per call (default 100, max 1000).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=1000))]
        max: Option<u32>,
        /// Optional operator reason recorded on the redrive event.
        #[arg(long)]
        reason: Option<String>,
        /// Preview matching rows without re-enqueuing.
        #[arg(long)]
        dry_run: bool,
        /// Spread the redriven tasks over this many seconds (issue #1832).
        /// 0 makes every task due at once. Default: 60 s for 1000 rows,
        /// scaled down for fewer rows. Maximum: 3600.
        #[arg(long, value_parser = clap::value_parser!(u64).range(0..=3600))]
        spread_secs: Option<u64>,
    },
}

/// Subcommands for `harvest completion-delivery` (issue #605).
#[derive(Debug, Subcommand)]
pub enum CompletionDeliveryCommand {
    /// List completion-callback deliveries registered for a workflow execution.
    ///
    /// Includes PENDING, INFLIGHT, DELIVERED, and FAILED rows, ordered by
    /// `callback_index`. Filtering by `--state` is applied client-side.
    List {
        /// Workflow execution ID.
        execution_id: String,
        /// Filter to a single delivery state: pending | inflight | delivered | failed.
        #[arg(long)]
        state: Option<String>,
    },
    /// Manually redrive a FAILED completion-callback delivery after fixing the receiver.
    ///
    /// Idempotent-shaped: redriving a delivery that is not currently FAILED
    /// returns `ok=false` with `outcome="not_failed"` instead of erroring.
    Redrive {
        /// Workflow execution ID that owns the delivery.
        execution_id: String,
        /// Completion-delivery row ID, as returned by `list`.
        delivery_id: String,
    },
}

/// Subcommands for `harvest worker` (issue #170).
#[derive(Debug, Subcommand)]
pub enum WorkerCommand {
    /// Request a graceful drain for a specific worker.
    ///
    /// Sets the worker status to `Draining` so it stops accepting new tasks.
    /// The worker itself will complete in-flight tasks and then transition to
    /// `Stopped`. Use `--wait` to block until the worker reaches a terminal
    /// state before the deadline.
    Drain {
        /// Worker ID to drain.
        worker_id: String,
        /// Drain-by deadline (RFC 3339, e.g. `2026-05-09T12:00:00Z`).
        /// When omitted the server uses its configured shutdown timeout.
        #[arg(long)]
        deadline: Option<String>,
        /// Block until the worker reaches `Stopped` or the deadline elapses.
        /// Polls `GET /workers/{id}` every 2 s; exits 1 on timeout.
        #[arg(long)]
        wait: bool,
        /// Maximum seconds to wait when `--wait` is set (default: 120).
        #[arg(long, default_value = "120")]
        wait_timeout_secs: u64,
    },
    /// Preview which workers would be targeted by a drain, without draining them.
    #[command(name = "drain-preview")]
    DrainPreview {
        /// Filter by task queue name.
        #[arg(long)]
        queue: Option<String>,
        /// Filter by shard id.
        #[arg(long)]
        shard_id: Option<i32>,
        /// Filter by lifecycle status (`Active`, `Draining`, `Stopped`).
        #[arg(long)]
        status: Option<String>,
        /// Maximum number of workers to return [1–500].
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=500))]
        limit: Option<i64>,
    },
    /// List registered workers.
    List {
        /// Filter by task queue name.
        #[arg(long)]
        queue: Option<String>,
        /// Filter by shard id.
        #[arg(long)]
        shard_id: Option<i32>,
        /// Filter by lifecycle status (`Active`, `Draining`, `Stopped`).
        #[arg(long)]
        status: Option<String>,
        /// Filter by health (`healthy` or `stale`).
        #[arg(long)]
        health: Option<String>,
        /// Maximum number of workers to return [1–500].
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=500))]
        limit: Option<i64>,
    },
    /// Show details for a single worker.
    Get {
        /// Worker ID.
        worker_id: String,
    },
    /// Show aggregated fleet health statistics.
    Health,
}

/// Subcommands for `harvest events`.
#[derive(Debug, Subcommand)]
pub enum EventsCommand {
    /// Open the SSE stream for a workflow execution and print events to stdout.
    ///
    /// Each SSE event block is printed as `<event-type>: <json-data>`.
    /// The stream terminates when the execution reaches a terminal state
    /// (`event: stream-end`) or when the connection is closed.
    Tail {
        /// Workflow execution ID to watch.
        execution_id: String,
        /// Resume from this `event_id` (issue #1405), sent as the
        /// Last-Event-ID header. NOT the shard-local `harvest_events.id` --
        /// this is the per-execution sequence number the server's `id:`
        /// SSE field carries. Events after it are replayed before entering
        /// live-tail mode.
        #[arg(long)]
        last_event_id: Option<i32>,
    },
}
