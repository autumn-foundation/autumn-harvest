//! The CLI error type and its exit codes.

use thiserror::Error;

/// CLI failure modes.
#[derive(Debug, Error)]
pub enum CliError {
    /// The TLS key exchange policy variable holds an unknown value (issue #2866).
    #[error("invalid {env}: {0}", env = autumn_harvest::pq_tls::POLICY_ENV)]
    TlsPolicy(#[from] autumn_harvest::pq_tls::UnknownKxPolicy),

    /// A supplied JSON string could not be parsed.
    #[error("invalid JSON for {label}: {source}")]
    InvalidJson {
        /// User-facing source label.
        label: &'static str,
        /// JSON parser error.
        source: serde_json::Error,
    },

    /// A supplied JSON file could not be read.
    #[error("failed to read {label} from {path}: {source}")]
    ReadJson {
        /// User-facing source label.
        label: &'static str,
        /// Path displayed to the user.
        path: String,
        /// I/O failure.
        source: std::io::Error,
    },

    /// Output could not be written to the requested file.
    #[error("failed to write output to {path}: {source}")]
    WriteOutput {
        /// Path displayed to the user.
        path: String,
        /// I/O failure.
        source: std::io::Error,
    },

    /// Both inline and file JSON sources were supplied for one field.
    #[error("{label} accepts either inline JSON or a file, not both")]
    ConflictingJsonSources {
        /// User-facing source label.
        label: &'static str,
    },

    /// A required input source (file or inline JSON) was not provided.
    #[error("{label}")]
    MissingInput {
        /// User-facing message.
        label: &'static str,
    },

    /// HTTP transport failed.
    #[error("request failed: {0}")]
    Request(#[from] reqwest::Error),

    /// The management API did not answer in time (issue #1832).
    #[error(
        "request timed out after {seconds} s; raise --http-timeout-secs \
         (HARVEST_HTTP_TIMEOUT_SECS) for a slow link"
    )]
    Timeout {
        /// The timeout that expired, in seconds.
        seconds: u64,
    },

    /// No connection to the management API in time (issue #1832).
    #[error("could not connect within {seconds} s; check --base-url and the network")]
    ConnectTimeout {
        /// The connect timeout that expired, in seconds.
        seconds: u64,
    },

    /// The Harvest API returned a non-success status.
    #[error("harvest API returned {status}: {body}")]
    Http {
        /// HTTP status code.
        status: reqwest::StatusCode,
        /// Response body text.
        body: String,
    },

    /// The generic signal route refused a reserved signal name (issue
    /// #2972). The name answers an agent wait, so it goes to an answer route.
    #[error("{message}\n{hint}")]
    ReservedSignalName {
        /// The message of the server. It names the answer route.
        message: String,
        /// The `harvest agents answer` command of the kind.
        hint: String,
    },

    /// API response JSON could not be parsed.
    #[error("failed to parse response JSON: {0}")]
    ParseResponse(serde_json::Error),

    /// JSON output could not be serialized.
    #[error("failed to serialize response JSON: {0}")]
    SerializeResponse(serde_json::Error),

    /// A `--search-attr` flag was missing the `=` separator.
    #[error("invalid --search-attr '{value}': expected 'key=value'")]
    InvalidSearchAttr {
        /// Original CLI argument value.
        value: String,
    },

    /// Preflight completed but reported a non-passing deploy-gate status.
    #[error("preflight overall_status={status}")]
    PreflightGate {
        /// Reported preflight status.
        status: String,
    },

    /// Shard health completed but the deploy gate found a non-ready target.
    #[error("shard health readiness gate failed")]
    ShardHealthGate,

    /// Replay canary completed but reported a non-passing verdict.
    #[error("replay canary gate failed: verdict={verdict}")]
    CanaryGate {
        /// Reported canary verdict.
        verdict: String,
    },

    /// A queue pause/resume was only partially applied across the fleet.
    #[error("queue mutation was only partially applied: {detail}")]
    QueuePartialMutation {
        /// Per-shard failure summary reported by the API.
        detail: String,
    },

    /// An activity pause/resume was only partially applied across the fleet.
    #[error("activity mutation was only partially applied: {detail}")]
    ActivityPartialMutation {
        /// Per-shard failure summary reported by the API.
        detail: String,
    },

    /// A queue name would be normalized away as a URL dot-segment.
    #[error(
        "invalid queue name '{value}': '.' and '..' are removed as dot-segments \
         when the request URL is parsed, which would silently retarget the \
         request at a different route"
    )]
    QueueNameDotSegment {
        /// Original CLI argument value.
        value: String,
    },

    /// A fairness key would be normalized away as a URL dot-segment.
    #[error(
        "invalid fairness key '{value}': '.' and '..' are removed as \
         dot-segments when the request URL is parsed, which would silently \
         retarget the request at a different route"
    )]
    FairnessKeyDotSegment {
        /// Original CLI argument value.
        value: String,
    },

    /// An activity name would be normalized away as a URL dot-segment.
    #[error(
        "invalid activity name '{value}': '.' and '..' are removed as \
         dot-segments when the request URL is parsed, which would silently \
         retarget the request at a different route"
    )]
    ActivityNameDotSegment {
        /// Original CLI argument value.
        value: String,
    },

    /// Version-gate guard found active usage or incomplete shard inspection.
    #[error("version usage guard failed")]
    VersionUsageGate,

    /// Retirement check found active old-version executions or an unavailable shard.
    #[error("version-gate retirement check failed")]
    RetirementCheckGate,

    /// Workflow-type reachability found an orphaned type, incomplete report, or transport error.
    ///
    /// `context` carries either the original transport error (connection failure,
    /// auth error, server 5xx) so operators can distinguish infra misconfiguration
    /// from an unsafe-handler-removal verdict.
    #[error("workflow-type reachability gate failed: {context}")]
    WorkflowReachabilityGate {
        /// Human-readable cause: transport error string or verdict summary.
        context: String,
    },

    /// Queue coverage found an uncovered task queue or an incomplete report.
    ///
    /// `context` carries either the original transport error (connection
    /// failure, auth error, server 5xx) so operators can distinguish infra
    /// misconfiguration from an unsafe-deploy verdict (issue #774).
    #[error("queue coverage gate failed: {context}")]
    QueueCoverageGate {
        /// Human-readable cause: transport error string or verdict summary.
        context: String,
    },

    /// `agents erase` timed out before the agent run ended (issue #2267).
    #[error(
        "agent '{agent_id}' did not end within {seconds} s; its inbox may hold work, so run \
         the command again"
    )]
    AgentEraseTimeout {
        /// The agent id.
        agent_id: String,
        /// The wait in seconds.
        seconds: u64,
    },

    /// `agents erase` sends several requests, so it has no single request.
    #[error("`agents erase` has no single API request")]
    AgentEraseIsMultiStep,

    /// `agents demotion clear` reads the state first, so it has no single
    /// request (issue #3005).
    #[error("`agents demotion clear` has no single API request")]
    AgentDemotionClearIsMultiStep,

    /// `agents profile activate` with no `--expected` reads the active
    /// version first, so it has no single request (issue #2374).
    #[error("`agents profile activate` with no --expected has no single API request")]
    AgentProfileActivateIsMultiStep,

    /// `agents profile policy <kind> set` reads the policy first, so it has
    /// no single request (issue #2394).
    #[error("`agents profile policy set` has no single API request")]
    AgentProfilePolicySetIsMultiStep,

    /// A stored DAG command that reads the active version first has no
    /// single request (issue #3269).
    #[error("this `dag` command reads the active version first, so it has no single API request")]
    StoredDagIsMultiStep,

    /// `--wait` timed out before the worker reached `Stopped`.
    #[error("timed out waiting for worker '{worker_id}' to stop (last status: {last_status})")]
    DrainWaitTimeout {
        /// Worker ID that did not reach `Stopped`.
        worker_id: String,
        /// Last observed lifecycle status.
        last_status: String,
    },

    /// The SSE event stream closed abnormally (e.g. slow consumer).
    #[error("SSE stream closed by server: {message}")]
    SseStreamError {
        /// Server-supplied error detail.
        message: String,
    },

    /// A CLI argument value was invalid (e.g. unrecognised scope format).
    #[error("{0}")]
    InvalidInput(String),

    /// `det-check` found determinism violations that fail the gate (issue #778).
    ///
    /// The findings themselves are already printed to stdout; this only carries
    /// the counts so `main` can exit with the right code. Exit code is `1`.
    #[error("det-check: {errors} hard-blocker finding(s), {warnings} warning(s)")]
    DetCheckFindings {
        /// Number of `Error`-severity findings.
        errors: usize,
        /// Number of `Warning`-severity findings.
        warnings: usize,
    },

    /// `backup verify` found a broken invariant in the restored snapshot
    /// (issue #943). Exit code is `1`.
    ///
    /// The report itself is already printed; this only carries the count so
    /// `main` can exit with the right code.
    #[error(
        "backup verify: {findings} incoherent finding(s) — DO NOT START WORKERS on this \
         restore. See the report above and docs/runbooks/backup-restore.md."
    )]
    RestoreIncoherent {
        /// Number of `Incoherent`-severity findings.
        findings: usize,
    },

    /// `backup verify` could not complete every check, so the restore's
    /// coherence could not be determined (issue #943). Exit code is `2`,
    /// distinct from a determined failure, so CI can tell "broken" apart from
    /// "unknown".
    ///
    /// Two causes: a shard that could not be connected to, and a probe that
    /// could not run (canonically a missing table — an unmigrated database).
    #[error(
        "backup verify: UNDETERMINED — {unreachable_shards} shard(s) unreachable, \
         {failed_probes} probe(s) could not run. Do not start workers on the strength \
         of this report."
    )]
    RestoreUndetermined {
        /// Number of shards that could not be reached.
        unreachable_shards: usize,
        /// Number of `Undetermined`-severity findings (probes that never ran).
        failed_probes: usize,
    },

    /// `schema check` found a backward-incompatible payload-schema change
    /// (issue #794).
    ///
    /// The diff itself is already printed to stdout; this only carries the
    /// count so `main` can exit with the right code. Exit code is `1`, per the
    /// issue's exit-code contract.
    #[error(
        "schema check: {breaking} breaking schema change(s) would break replay of in-flight \
         executions. Acknowledge a deliberate migration with `harvest schema update \
         --acknowledge \"<why this is safe>\"`."
    )]
    SchemaContractBreaking {
        /// Number of breaking deltas.
        breaking: usize,
    },

    /// `schema check --acknowledged-in` found a breaking change the artifact
    /// does not record (issue #794).
    ///
    /// The escape hatch is auditable by construction: absorbing a break writes
    /// a justification into the artifact. This fires when the artifact moved
    /// over a break with no such record. That is the shape of a hand-edited
    /// baseline. The ordinary check cannot see it, because the artifact and the
    /// generated contract already agree. Exit code is `1`.
    #[error(
        "schema check: {missing} breaking schema change(s) since the previous revision of the \
         artifact carry no acknowledgement:\n{detail}\nThe artifact appears to have absorbed a \
         break without recording why. Regenerate it with `harvest schema update --acknowledge \
         \"<why this is safe>\"` instead of editing it by hand."
    )]
    SchemaContractUnacknowledged {
        /// Number of breaking deltas with no covering record.
        missing: usize,
        /// One line per unrecorded break.
        detail: String,
    },

    /// The acknowledgement log lost a record it previously carried.
    ///
    /// The log is append-only, and the coverage check above relies on that. It
    /// subtracts the records the previous revision already had, so a stale one
    /// cannot cover a fresh break. Retargeting an existing record defeats that
    /// subtraction: it edits the break the record names instead of appending.
    /// Neither the ordinary diff nor the coverage check can see it. A vanished
    /// record is its one observable signature. Exit code is `1`.
    #[error(
        "schema check: {dropped} acknowledgement record(s) present in the previous revision of \
         the artifact are missing now:\n{detail}\nThe acknowledgement log is append-only. Restore \
         the record(s) and append a new one with `harvest schema update --acknowledge \
         \"<why this is safe>\"` instead of editing an existing entry."
    )]
    SchemaContractAuditLogRewritten {
        /// Number of records the previous revision carried that are now gone.
        dropped: usize,
        /// One line per vanished record.
        detail: String,
    },

    /// `debug replay` was given a breakpoint that never matched (issue #949).
    ///
    /// The trace overview is already printed to stdout; this only signals the
    /// exit code. Exit code is `1`.
    #[error("debug replay: breakpoint never hit")]
    DebugBreakpointMissed,

    /// `debug replay --step N` was given an index past the end of the trace
    /// (issue #949). Exit code is `1`.
    #[error("debug replay: step {index} is out of range (trace has {len} steps)")]
    DebugStepOutOfRange {
        /// The requested step index.
        index: usize,
        /// How many steps the trace actually has.
        len: usize,
    },

    /// `debug diff` found a divergence (issue #949).
    ///
    /// The report itself is already printed to stdout; this only signals the
    /// exit code. Mirrors `diff(1)`: exit `1` means "differences found", not
    /// "the tool failed". Exit code is `1`.
    #[error("debug diff: traces diverge at step {step_index}")]
    DebugDivergence {
        /// The step index at which the two traces first differ.
        step_index: usize,
    },

    /// `debug diff` compared only a **prefix** of the two traces because at
    /// least one was capped by `max_steps`, and found no difference in it
    /// (issue #949).
    ///
    /// This is deliberately *not* exit `0`. "No difference in the examined
    /// part" is not "these agree". A CI gate that treats it as a pass trusts an
    /// unexamined suffix. Exit code is `2`, as for the other "could not
    /// determine" gates (`WorkflowReachabilityGate`, `QueueCoverageGate`,
    /// `RestoreUndetermined`). A script can then tell it apart from `1` =
    /// "differences found".
    #[error("debug diff: inconclusive — {reason} (compared {examined} steps)")]
    DebugDiffInconclusive {
        /// How many steps were actually compared.
        examined: usize,
        /// Why the comparison could not reach a verdict. Distinguishes an
        /// unexamined suffix (a `--max-steps` cap) from two builds that both
        /// failed to replay, which agree only because neither answered.
        reason: &'static str,
    },

    /// A terminal operation failed while running the interactive stepper
    /// (issue #949). Exit code is `1`.
    #[error("debug replay: terminal {op} failed: {reason}")]
    DebugTerminal {
        /// The terminal operation that failed.
        op: &'static str,
        /// The underlying error, rendered.
        reason: String,
    },

    /// A `migrate` operation failed against one database (issue #1240).
    ///
    /// The DSN is redacted before it reaches this message. Deploy pipelines run
    /// a migration command, and their logs are more widely readable than the
    /// credential in `harvest.database.url`. Exit code is `1`.
    #[error("migrate: {database}: {reason}")]
    Migrate {
        /// Redacted DSN of the database the operation was pointed at.
        database: String,
        /// The underlying failure, rendered.
        reason: String,
    },

    /// `migrate status --check` found a pending migration (issue #1240).
    ///
    /// The report itself is already printed; this only signals the exit code.
    /// Exit code is `1` — "determined: not migrated", as distinct from the
    /// exit-`2` gates that mean "could not determine".
    // The remedy names the flags on purpose. This gate reports on exactly the
    // sets it was handed. A `--check` can carry `--include-dir`. A bare
    // `harvest migrate run` after it applies the embedded set only and exits 0.
    // The migration that failed the gate then stays unapplied.
    #[error(
        "migrate status: {pending} pending migration(s) across {databases} database(s) — \
         run `harvest migrate run` with the SAME --database-url and --include-dir \
         flags you passed here, before rolling replicas"
    )]
    MigrationsPending {
        /// Total pending migrations across every inspected database.
        pending: usize,
        /// How many databases still have at least one pending migration.
        databases: usize,
    },

    /// `migrate status --check` found nothing pending, but this CLI is older
    /// than the app, so it cannot see the newer migrations.
    ///
    /// Exit code is `2`, "could not determine". A match with the app version
    /// can still show that nothing is pending.
    #[error("migrate status: cannot confirm that no migration is pending: {0}")]
    MigrateCliOutdated(String),
}

impl CliError {
    /// Process exit code associated with this error.
    #[must_use]
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::PreflightGate { status } if status == "warn" => 2,
            // Issues #520 and #774 give the workflow-reachability and
            // queue-coverage gates exit code 2. CI can then tell "an orphaned/
            // partial/uncovered deploy hazard" from a transport/usage failure
            // (exit 1).
            //
            // Issue #943 joins them for the same reason. "Could not determine"
            // (a shard was unreachable) differs from "determined broken" (exit
            // 1). An operator drill script can then retry a transient shard
            // outage instead of declaring the restore unusable.
            //
            // Issue #949's `debug diff` joins them too. A capped comparison
            // examined only a prefix. So "inconclusive" differs from `1` =
            // "differences found" and from `0` = "compared in full and agree".
            Self::WorkflowReachabilityGate { .. }
            | Self::QueueCoverageGate { .. }
            | Self::RestoreUndetermined { .. }
            | Self::MigrateCliOutdated(_)
            | Self::DebugDiffInconclusive { .. } => 2,
            _ => 1,
        }
    }
}
