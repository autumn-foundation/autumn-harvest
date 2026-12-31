//! Subcommand trees for workflow, handoff and DAG.

use super::args::ResetSignalReapply;
use super::paths::parse_idempotency_key;
use clap::Subcommand;
use std::path::PathBuf;

#[derive(Debug, Subcommand)]
pub enum WorkflowCommand {
    /// List workflow executions.
    #[command(alias = "ls")]
    List {
        /// Maximum number of rows to return.
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=200))]
        limit: Option<i64>,
        /// Filter by workflow execution state. Repeat the flag or pass a
        /// comma-separated list to match any of several states.
        #[arg(long, value_delimiter = ',')]
        state: Vec<String>,
        /// Filter by registered workflow name (exact match).
        #[arg(long)]
        workflow_name: Option<String>,
        /// Filter by a `search_attrs` key/value pair (`key=value`). Repeat to
        /// AND multiple predicates together.
        #[arg(long = "search-attr", value_name = "KEY=VALUE")]
        search_attr: Vec<String>,
        /// Filter by a typed comparison/set predicate over a search attribute,
        /// as `key:op:value`. The op is one of eq, ne, gt, gte, lt, lte, in,
        /// exists (e.g. `amount:gt:10000`, `phase:in:blocked,awaiting_approval`,
        /// `phase:exists`). Repeat to AND multiple predicates together. Forwarded
        /// verbatim to the `search_attr_filter` API param (issue #506).
        #[arg(long = "search-attr-filter", value_name = "KEY:OP:VALUE")]
        search_attr_filter: Vec<String>,
        /// Filter by owner (exact match).
        #[arg(long)]
        owner: Option<String>,
        /// Only return executions that have made no event progress for at
        /// least this many minutes. Excludes workflows correctly sleeping on
        /// a future-dated durable timer unless --include-sleeping is also set.
        #[arg(long)]
        no_progress_minutes: Option<i64>,
        /// Include executions sleeping on a future-dated durable timer in the
        /// stalled-workflow results. Only meaningful with --no-progress-minutes.
        #[arg(long)]
        include_sleeping: bool,
        /// Operator early warning for workflow history bloat (issue #704).
        /// Returns only live (non-terminal) executions whose recorded event
        /// count is at least this many, sorted by history size descending.
        ///
        /// Distinct from the general-purpose `min_history_events` filter of the
        /// server (issue #493, not CLI-exposed). That filter composes with
        /// `--state`/pagination. It does not restrict to live executions or
        /// force this sort order.
        #[arg(long = "history-bloat-min-events")]
        history_bloat_min_events: Option<u64>,
        /// Filter by workflow-start provenance (issue #740). Values: api,
        /// schedule, backfill, `signal_with_start`, `update_with_start`,
        /// `completion_trigger`, webhook, broker, child, batch,
        /// `continue_as_new`, reset, rerun, outbox, transactional, fork.
        /// `unknown` matches pre-upgrade/NULL rows. The server rejects any
        /// other value with a 400.
        #[arg(long = "start-source")]
        start_source: Option<String>,
    },
    /// List tiered/summary-retention execution summaries (issue #752).
    ///
    /// Summaries are compact rows the retention janitor demotes a hard-deleted
    /// terminal execution into instead of losing it entirely. Admin-guarded.
    Summaries {
        /// Filter by registered workflow name (exact match).
        #[arg(long)]
        workflow_name: Option<String>,
        /// Filter by workflow ID (exact match).
        #[arg(long)]
        workflow_id: Option<String>,
        /// Filter by terminal state. Repeat the flag or pass a comma-separated
        /// list to match any of several states.
        #[arg(long, value_delimiter = ',')]
        state: Vec<String>,
        /// Only summaries whose `completed_at` is on or after this RFC 3339
        /// timestamp (e.g. 2026-01-01T00:00:00Z).
        #[arg(long)]
        completed_after: Option<String>,
        /// Only summaries whose `completed_at` is on or before this RFC 3339
        /// timestamp.
        #[arg(long)]
        completed_before: Option<String>,
        /// Filter by a `search_attrs` key/value pair (`key=value`). Repeat to
        /// AND multiple containment predicates together.
        #[arg(long = "search-attr", value_name = "KEY=VALUE")]
        search_attr: Vec<String>,
        /// Maximum number of rows to return.
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=500))]
        limit: Option<i64>,
        /// Opaque keyset pagination cursor returned by the previous response.
        #[arg(long)]
        cursor: Option<String>,
        /// Sort direction: `desc` (default, newest-first) or `asc`.
        #[arg(long, value_parser = ["asc", "desc"])]
        order: Option<String>,
        /// Print the raw JSON API payload instead of a human table.
        #[arg(long)]
        json: bool,
    },
    /// Get one workflow execution and event history.
    Get {
        /// Workflow execution ID.
        execution_id: String,
    },
    /// Show what a workflow is currently waiting on.
    Stack {
        /// Workflow execution ID.
        execution_id: String,
    },
    /// Reconstruct a workflow execution's timeline (per-step durations, wait vs
    /// exec split, slowest step) from recorded history.
    Timeline {
        /// Workflow execution ID.
        execution_id: String,
    },
    /// Read the durable per-execution author log lines a workflow emitted via
    /// `ctx.logger()` / `ctx.log_info` / `log_warn` / `log_error`.
    ///
    /// Requires the opt-in durable sink
    /// (`HarvestBuilder::workflow_log_persistence`); with it disabled every
    /// execution returns an empty list. Lines are observational only: they are
    /// not part of the event history and are never replayed.
    Logs {
        /// Workflow execution ID.
        execution_id: String,
        /// Only show lines at this level. Repeat, or comma-separate, to allow
        /// several. One of: info, warn, error.
        #[arg(long = "level")]
        level: Vec<String>,
        /// Page size (default 200, max 1000).
        #[arg(long)]
        limit: Option<i64>,
        /// Exclusive keyset cursor: the previous page's last `seq`.
        #[arg(long)]
        cursor: Option<i64>,
        /// RFC 3339 exclusive lower bound on `occurred_at`.
        #[arg(long)]
        since: Option<String>,
    },
    /// Show the open awaitables an execution is parked on (pending activities,
    /// unfired timers, awaited-but-unsent signals, pending children,
    /// `await_condition` parks, pending updates), replay-derived.
    Awaitables {
        /// Workflow execution ID.
        execution_id: String,
    },
    /// Diagnose why one execution is stuck, in a single call.
    ///
    /// Prints a one-word health verdict plus the discriminated root cause.
    /// Causes include no live worker on the queue, circuit open, retry backoff,
    /// rate-limited, concurrency-deferred, queue paused, awaiting a signal, and
    /// sleeping on a timer.
    ///
    /// For a determinism verdict on a code change instead, see
    /// `workflow replay-diagnosis`.
    Diagnose {
        /// Workflow execution ID.
        execution_id: String,
        /// Print the raw JSON body instead of the rendered verdict.
        #[arg(long)]
        json: bool,
    },
    /// Render the recursive descendant lineage tree for an execution across all
    /// shards.
    ///
    /// The tree is the spawn topology of a saga or fan-out, annotated with the
    /// state of each descendant.
    Tree {
        /// Root workflow execution ID (may be any node in the tree; the
        /// response is the subtree below it).
        execution_id: String,
        /// Print the per-state descendant roll-up instead of the tree.
        #[arg(long)]
        summary: bool,
        /// Recursion depth cap below the root (1-50, default 20).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=50))]
        max_depth: Option<u32>,
        /// Total node cap including the root (1-10000, default 1000).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=10_000))]
        max_nodes: Option<u32>,
        /// Emit raw JSON instead of the default rendering.
        #[arg(long)]
        json: bool,
    },
    /// Reconstruct the ordered continue-as-new run chain a workflow execution
    /// belongs to, resolvable from any member (origin, middle, or tail).
    RunChain {
        /// Workflow execution ID of any member of the chain.
        execution_id: String,
        /// Emit raw JSON instead of the default table.
        #[arg(long)]
        json: bool,
    },
    /// Replay a single execution's recorded history against the currently
    /// registered workflow handler and report a structured determinism verdict
    /// (clean, diverged, failed, not-registered, or not-replayable).
    ///
    /// For a stall root cause instead, see `workflow diagnose`.
    ReplayDiagnosis {
        /// Workflow execution ID to replay.
        execution_id: String,
    },
    /// List child workflow executions for a parent execution.
    Children {
        /// Parent workflow execution ID.
        execution_id: String,
        /// Filter by child workflow status. Repeat the flag or pass a
        /// comma-separated list to match any of several statuses.
        #[arg(long, value_delimiter = ',')]
        status: Vec<String>,
        /// Filter by registered child workflow name (exact match).
        #[arg(long)]
        workflow_name: Option<String>,
        /// Maximum number of rows to return.
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=500))]
        limit: Option<i64>,
        /// Opaque pagination cursor returned by the previous response.
        #[arg(long)]
        cursor: Option<String>,
        /// Recursive descent depth; 0 returns direct children only.
        #[arg(long, value_parser = clap::value_parser!(u8).range(0..=5))]
        depth: Option<u8>,
        /// Print the raw JSON API payload instead of a human table.
        #[arg(long)]
        json: bool,
    },
    /// Start a workflow execution.
    Start {
        /// Registered workflow name.
        workflow_name: String,
        /// Stable workflow ID for idempotent starts.
        #[arg(long)]
        workflow_id: Option<String>,
        /// Queue to place the initial workflow task on.
        #[arg(long)]
        queue: Option<String>,
        /// Inline JSON workflow input.
        #[arg(long, conflicts_with = "input_file")]
        input_json: Option<String>,
        /// File containing JSON workflow input. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "input_json")]
        input_file: Option<PathBuf>,
        /// Inline JSON memo.
        #[arg(long, conflicts_with = "memo_file")]
        memo_json: Option<String>,
        /// File containing JSON memo. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "memo_json")]
        memo_file: Option<PathBuf>,
        /// Inline JSON search attributes.
        #[arg(long, conflicts_with = "search_attrs_file")]
        search_attrs_json: Option<String>,
        /// File containing JSON search attributes. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "search_attrs_json")]
        search_attrs_file: Option<PathBuf>,
        /// Execution timeout in seconds.
        #[arg(long)]
        execution_timeout_secs: Option<i64>,
        /// How to handle a duplicate `(workflow_name, workflow_id)` start.
        /// One of: `allow_duplicate` (default), `reject_duplicate`,
        /// `allow_duplicate_failed_only`, `terminate_if_running`.
        #[arg(long, value_name = "POLICY")]
        reuse_policy: Option<String>,
        /// How to handle a collision with a currently-active (RUNNING/PAUSED)
        /// prior (issue #685). Orthogonal to `--reuse-policy` (which governs
        /// terminal priors). One of: `unspecified` (default), `fail`,
        /// `use_existing`, `terminate_existing`.
        #[arg(long, value_name = "POLICY")]
        conflict_policy: Option<String>,
        /// Target ISO 8601 / RFC 3339 timestamp to start the workflow.
        #[arg(long)]
        start_at: Option<String>,
        /// Delay duration before starting the workflow (e.g. "10s", "5m").
        #[arg(long)]
        delay: Option<String>,
        /// Pin this workflow to a concrete shard (issue #697). Mutually
        /// exclusive with `--residency-key`. An unknown or drained shard is
        /// rejected with `400`, never silently re-hashed.
        #[arg(long, value_name = "SHARD", conflicts_with = "residency_key")]
        shard_id: Option<i32>,
        /// Pin this workflow via an operator-declared residency key (issue
        /// #697), e.g. `eu`. Mutually exclusive with `--shard-id`. An
        /// undeclared key is rejected with `400`.
        #[arg(long, value_name = "KEY")]
        residency_key: Option<String>,
    },
    /// Cancel a workflow execution.
    Cancel {
        /// Workflow execution ID.
        execution_id: String,
        /// Cancellation reason.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Pause a running workflow execution (operator intervention).
    ///
    /// While paused the executor dispatches no new commands for the execution;
    /// in-flight activities run to completion. PAUSED is a non-terminal active
    /// state — resume with `harvest workflow resume`. Pausing an
    /// already-paused execution is a no-op.
    Pause {
        /// Workflow execution ID.
        execution_id: String,
        /// Human-readable pause reason (max 500 chars), recorded in audit log.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Resume a paused workflow execution, waking the parked task.
    Resume {
        /// Workflow execution ID.
        execution_id: String,
    },
    /// Set, update, or clear an execution's operator-mutable triage tags:
    /// owner, severity, and a free-text note (issue #759).
    ///
    /// A plain metadata update on the execution row. It appends no workflow
    /// event, the workflow function never reads it, and it has zero
    /// replay-determinism impact. Distinct from author-controlled
    /// `search_attrs`. `owner`/`severity` set this way are immediately
    /// reflected in `harvest workflow list --owner ... --severity ...`.
    /// Works on any lifecycle state (RUNNING, PAUSED, FAILED, COMPLETED,
    /// ...). Idempotent: re-running with the same flags is a no-op.
    Annotate {
        /// Workflow execution ID.
        execution_id: String,
        /// New owner (e.g. a team or on-call handle).
        #[arg(long, conflicts_with = "clear_owner")]
        owner: Option<String>,
        /// Clear the owner (sends an explicit JSON null).
        #[arg(long)]
        clear_owner: bool,
        /// New severity/priority label (freeform, e.g. "P1").
        #[arg(long, conflicts_with = "clear_severity")]
        severity: Option<String>,
        /// Clear the severity (sends an explicit JSON null).
        #[arg(long)]
        clear_severity: bool,
        /// New free-text triage note.
        #[arg(long, conflicts_with = "clear_note")]
        note: Option<String>,
        /// Clear the note (sends an explicit JSON null).
        #[arg(long)]
        clear_note: bool,
    },
    /// Erase PII payload fields from a completed workflow execution (GDPR Art. 17).
    ///
    /// Replaces all payload-bearing fields (`input`, `output`, `payload`, `details`,
    /// `value`, `last_completion_result`) with a tombstone marker. The execution
    /// itself and its audit trail are preserved. Only terminal executions
    /// (COMPLETED, FAILED, CANCELLED, `TIMED_OUT`, `CONTINUED_AS_NEW`, TERMINATED)
    /// can be erased. Cascades to terminal child executions on the same shard,
    /// and to each terminal completion-trigger target that the run started.
    /// This operation is irreversible.
    ErasePayloads {
        /// Workflow execution ID.
        execution_id: String,
        /// Erasure reason (e.g. "GDPR Art. 17 request ID: DSR-12345"), recorded in audit log.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Force a backing-off activity to retry immediately, skipping its backoff.
    RetryActivity {
        /// Workflow execution ID.
        workflow_id: String,
        /// Activity execution ID (the id surfaced by `workflow stack`).
        activity_exec_id: String,
    },
    /// Force-fail a hung in-flight (RUNNING) activity, skipping all remaining
    /// retries.
    ///
    /// The owning workflow observes the distinct `OperatorForceFailed` error
    /// type and advances to its own failure/compensation path — it is NOT
    /// terminated. Re-issuing the command on an already-forced activity is an
    /// idempotent no-op success.
    FailActivity {
        /// Workflow execution ID.
        workflow_id: String,
        /// Activity execution ID (the id surfaced by `workflow stack`).
        activity_exec_id: String,
        /// Human-readable reason recorded in the forced failure (e.g. an
        /// incident id).
        #[arg(long)]
        reason: Option<String>,
    },
    /// Fork a workflow execution at an event boundary.
    Reset {
        /// Workflow execution ID.
        execution_id: String,
        /// Last event ID to carry into the fork.
        #[arg(long = "to-event")]
        reset_to_event_id: i64,
        /// Recovery reason recorded in reset marker events.
        #[arg(long)]
        reason: String,
        /// Operator identity recorded in reset marker events.
        #[arg(long, default_value = "cli")]
        operator_id: String,
        /// How to handle undelivered source signals.
        #[arg(long, value_enum, default_value = "drop")]
        signal_reapply: ResetSignalReapply,
        /// Validate and print the reset plan without committing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Re-run a terminal workflow execution as a brand-new run.
    ///
    /// The complement to `reset`. Reset forks an execution mid-history so the
    /// surviving prefix is replayed. A re-run replays nothing. It starts the
    /// whole workflow over from the recorded start parameters of the source
    /// run. These are the input, queue, memo, search attributes, timeouts, SLA,
    /// owner/severity, context headers, retry policy and completion callbacks.
    ///
    /// The source must be terminal (`COMPLETED`, `FAILED`, `CANCELLED`,
    /// `TIMED_OUT`, `TERMINATED`). A `RUNNING`/`PAUSED` or already-sealed
    /// `CONTINUED_AS_NEW` source is rejected. Admin-only, and NOT idempotent.
    /// The default re-run seals the source to `CONTINUED_AS_NEW` to free its
    /// business key, so a second identical call returns `409`.
    Rerun {
        /// Workflow execution ID of the terminal source run.
        execution_id: String,
        /// Inline JSON input override for the new run. Omit to clone the
        /// source's stored input verbatim; required when the source's input
        /// has been erased.
        #[arg(long, conflicts_with = "input_file")]
        input_json: Option<String>,
        /// File containing the JSON input override. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "input_json")]
        input_file: Option<PathBuf>,
        /// Business-key override for the new run. Omit to reuse the source's
        /// workflow ID, which seals the source to `CONTINUED_AS_NEW`; supplying
        /// one starts under a different key and leaves the source untouched.
        #[arg(long)]
        workflow_id: Option<String>,
    },
    /// Send a signal to a workflow execution.
    Signal {
        /// Workflow execution ID.
        execution_id: String,
        /// Registered signal name.
        signal_name: String,
        /// Inline JSON signal payload.
        #[arg(long, conflicts_with = "payload_file")]
        payload_json: Option<String>,
        /// File containing JSON signal payload. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "payload_json")]
        payload_file: Option<PathBuf>,
        /// Exactly-once delivery key (issue #753). Repeated deliveries with
        /// the same key for the same execution land exactly one
        /// `SignalReceived` event; the response reports
        /// `signal_delivered=false` for the deduped retries. Omit to keep the
        /// legacy at-least-once behavior (every call delivers a distinct
        /// signal event). Typically a stable upstream event id (e.g. a Stripe
        /// event id or SQS message id). An empty key is rejected — the server
        /// treats an empty `?idempotency_key=` as omitted, which would
        /// silently degrade an intended exactly-once delivery to
        /// at-least-once.
        #[arg(long, value_name = "KEY", value_parser = parse_idempotency_key)]
        idempotency_key: Option<String>,
    },
    /// Query workflow state.
    Query {
        /// Workflow execution ID.
        execution_id: String,
        /// Registered query name.
        query_name: String,
    },
    /// Send a synchronous update request to a running workflow.
    Update {
        /// Workflow execution ID.
        execution_id: String,
        /// Registered update handler name.
        update_name: String,
        /// Inline JSON input for the update handler.
        #[arg(long, conflicts_with = "input_file")]
        input_json: Option<String>,
        /// File containing JSON input. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "input_json")]
        input_file: Option<PathBuf>,
        /// How long to wait for the result.
        /// `admitted` — return immediately after durable admission (202).
        /// `completed` — block until the handler returns (default).
        #[arg(long, value_name = "MODE", default_value = "completed")]
        wait: String,
        /// Timeout in seconds when `--wait completed` (default: 30).
        #[arg(long, value_name = "SECS")]
        timeout_secs: Option<u64>,
    },
    /// Look up the durable result of a previously admitted update.
    UpdateResult {
        /// Workflow execution ID.
        execution_id: String,
        /// Update ID returned by a prior `harvest workflow update` call.
        update_id: String,
    },
    /// List declarative query and update handlers registered for a workflow type.
    Handlers {
        /// Registered workflow name.
        workflow_name: String,
    },
    /// Reset a cohort of workflow executions to a shared semantic point (issue #538).
    ///
    /// Selects candidates via the filter grammar, resolves the logical anchor
    /// per execution, and returns a per-execution outcome list. Use
    /// `--preview` to resolve without forking.
    BatchReset {
        /// Inline JSON filter (e.g. `'{"states":["FAILED"],"workflow_name":"my_flow"}'`).
        #[arg(long, conflicts_with = "filter_file")]
        filter_json: Option<String>,
        /// File containing the JSON filter. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "filter_json")]
        filter_file: Option<PathBuf>,
        /// Reset to a specific event ID (preserved for each execution individually).
        #[arg(long, conflicts_with_all = ["first_activity", "last_workflow_task"])]
        event_id: Option<i64>,
        /// Reset each execution just before the first scheduling of this activity name.
        #[arg(long, value_name = "ACTIVITY_NAME", conflicts_with_all = ["event_id", "last_workflow_task"])]
        first_activity: Option<String>,
        /// Reset each execution to the most-recent clean workflow-task boundary.
        #[arg(long, conflicts_with_all = ["event_id", "first_activity"])]
        last_workflow_task: bool,
        /// Recovery reason recorded in reset marker events.
        #[arg(long)]
        reason: String,
        /// Operator identity recorded in reset marker events.
        #[arg(long, default_value = "cli")]
        operator_id: String,
        /// How to handle undelivered source signals.
        #[arg(long, value_enum, default_value = "drop")]
        signal_reapply: ResetSignalReapply,
        /// Resolve the semantic point per execution but do not fork any execution.
        #[arg(long)]
        preview: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum HandoffCommand {
    /// List external activity handoffs.
    List {
        /// Filter by handoff state. Repeat the flag or pass a comma-separated list.
        #[arg(long, value_delimiter = ',')]
        state: Vec<String>,
        /// Filter by registered workflow name.
        #[arg(long)]
        workflow_name: Option<String>,
        /// Filter by workflow execution ID.
        #[arg(long)]
        execution_id: Option<String>,
        /// Filter by registered activity name.
        #[arg(long)]
        activity_name: Option<String>,
        /// Filter by external activity token.
        #[arg(long)]
        token: Option<String>,
        /// Restrict inspection to one shard.
        #[arg(long)]
        shard_id: Option<i32>,
        /// Return handoffs due before this RFC3339 timestamp.
        #[arg(long)]
        due_before: Option<String>,
        /// Return handoffs last updated before this RFC3339 timestamp.
        #[arg(long)]
        updated_before: Option<String>,
        /// Maximum number of rows to return.
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=500))]
        limit: Option<i64>,
        /// Print the raw JSON API payload instead of a human table.
        #[arg(long)]
        json: bool,
    },
    /// Inspect one external activity handoff by token.
    #[command(alias = "get")]
    Inspect {
        /// External activity token.
        token: String,
        /// Print the raw JSON API payload instead of a human table.
        #[arg(long)]
        json: bool,
    },
    /// Complete an external activity handoff by token.
    Complete {
        /// External activity token.
        token: String,
        /// JSON value to send as the activity output.
        #[arg(long, conflicts_with = "output_file")]
        output_json: Option<String>,
        /// File containing JSON output. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "output_json")]
        output_file: Option<PathBuf>,
        /// Full JSON request body. Use this to send `{ "output": ... }` directly.
        #[arg(long, conflicts_with = "request_file")]
        request_json: Option<String>,
        /// File containing the full JSON request body. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "request_json")]
        request_file: Option<PathBuf>,
    },
    /// Fail an external activity handoff by token.
    Fail {
        /// External activity token.
        token: String,
        /// String error to record on the external activity.
        #[arg(long)]
        error: Option<String>,
        /// JSON error details, compacted into the recorded error string.
        #[arg(long, conflicts_with = "error_file")]
        error_json: Option<String>,
        /// File containing JSON error details. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "error_json")]
        error_file: Option<PathBuf>,
        /// Full JSON request body. Use this to send `{ "error": "...", "retryable": false }`.
        #[arg(long, conflicts_with = "request_file")]
        request_json: Option<String>,
        /// File containing the full JSON request body. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "request_json")]
        request_file: Option<PathBuf>,
        /// Mark the external failure as retryable for workflow replay.
        #[arg(long)]
        retryable: bool,
    },
    /// Heartbeat an external activity handoff and optionally extend its deadline.
    #[command(alias = "extend")]
    Heartbeat {
        /// External activity token.
        token: String,
        /// Seconds to extend the deadline from now.
        #[arg(long)]
        extend_by_secs: Option<u64>,
        /// Full JSON request body. Use this to send `{ "extend_by_secs": 3600 }`.
        #[arg(long, conflicts_with = "request_file")]
        request_json: Option<String>,
        /// File containing the full JSON request body. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "request_json")]
        request_file: Option<PathBuf>,
    },
}

#[derive(Debug, Subcommand)]
pub enum DagCommand {
    /// List DAG schedules.
    List,
    /// List runs for a DAG.
    Runs {
        /// Registered DAG name.
        dag_name: String,
    },
    /// Trigger a DAG run.
    Trigger {
        /// Registered DAG name.
        dag_name: String,
        /// Inline JSON DAG run config.
        #[arg(long, conflicts_with = "conf_file")]
        conf_json: Option<String>,
        /// File containing JSON DAG run config. Use `-` for stdin.
        #[arg(long, value_name = "PATH", conflicts_with = "conf_json")]
        conf_file: Option<PathBuf>,
    },
    /// Pause a DAG schedule.
    Pause {
        /// Registered DAG name.
        dag_name: String,
    },
    /// Unpause a DAG schedule.
    Unpause {
        /// Registered DAG name.
        dag_name: String,
    },
    /// Retry a failed DAG run from one or more failed nodes (issue #366).
    ///
    /// Re-executes the named node(s) and every node declared downstream of
    /// them, carrying over the recorded results of all upstream nodes. Use
    /// `--dry-run` first to preview the resolved reset point and the exact
    /// re-execute / carry-over sets without committing.
    Retry {
        /// Registered (unified) DAG name.
        dag_name: String,
        /// The failed DAG run's execution id.
        run_exec_id: String,
        /// Node (activity) name to retry from. Repeatable.
        #[arg(long = "from-node", value_name = "NODE", required = true)]
        from_node: Vec<String>,
        /// Operator-supplied recovery reason (recorded in the audit trail).
        #[arg(long)]
        reason: String,
        /// Operator identity for audit. Defaults to the global `--actor`.
        #[arg(long)]
        operator_id: Option<String>,
        /// Preview the plan without committing any write.
        #[arg(long)]
        dry_run: bool,
    },
    /// Set an operator override on the schedule of a DAG (issue #2388).
    ///
    /// The override wins over the code value and survives a restart. A flag
    /// that you omit keeps the stored override of its field.
    SetSchedule {
        /// Registered DAG name.
        dag_name: String,
        /// New interval in seconds.
        #[arg(long, conflicts_with_all = ["cron", "manual"])]
        interval: Option<u64>,
        /// New cron expression (e.g. `"0 3 * * *"`).
        #[arg(long, conflicts_with_all = ["interval", "manual"])]
        cron: Option<String>,
        /// Fire the DAG only on a manual trigger.
        #[arg(long, conflicts_with_all = ["interval", "cron"])]
        manual: bool,
        /// IANA timezone of the cron expression (e.g. `"Europe/Berlin"`).
        /// Valid only with `--cron`.
        #[arg(long)]
        timezone: Option<String>,
        /// New catchup flag: `true` or `false`.
        #[arg(long, value_name = "BOOL")]
        catchup: Option<bool>,
        /// New maximum number of active runs.
        #[arg(long)]
        max_active_runs: Option<u32>,
        /// New fire jitter in seconds. 0 disables jitter.
        #[arg(long)]
        jitter_secs: Option<u64>,
        /// New overlap policy: skip, `buffer_one`, `buffer_all`, `cancel_other`,
        /// `terminate_other` or `allow_all`.
        #[arg(long)]
        overlap_policy: Option<String>,
        /// New buffer cap under `buffer_all`.
        #[arg(long)]
        buffer_all_max: Option<u32>,
        /// Operator reason stored with the override.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Check a stored DAG document and show its hash, with no write
    /// (issue #3269).
    Check {
        /// The document: a JSON or YAML file, or `-` for stdin.
        file: PathBuf,
    },
    /// Publish a stored DAG document. A running deploy runs it with no new
    /// build (issue #3269).
    Publish(crate::stored_dag::PublishArgs),
    /// List the active version of each stored DAG.
    Published,
    /// List the versions of one stored DAG.
    Versions {
        /// Stored DAG name.
        name: String,
    },
    /// Show one version of a stored DAG, with its document. Without a hash,
    /// show the active version.
    Show {
        /// Stored DAG name.
        name: String,
        /// Content hash of the version.
        hash: Option<String>,
    },
    /// Show the activation log of one stored DAG.
    Activations {
        /// Stored DAG name.
        name: String,
    },
    /// Make one published version of a stored DAG the active one.
    Activate(crate::stored_dag::ActivateArgs),
    /// Make the previous active version of a stored DAG active again.
    Rollback {
        /// Stored DAG name.
        name: String,
    },
    /// Start a run of the active version of a stored DAG.
    Run(crate::stored_dag::RunArgs),
    /// Remove the operator override of a DAG, so every field takes its code
    /// value again (issue #2388).
    ClearOverride {
        /// Registered DAG name.
        dag_name: String,
        /// Operator reason, recorded in the audit trail.
        #[arg(long)]
        reason: Option<String>,
    },
}
