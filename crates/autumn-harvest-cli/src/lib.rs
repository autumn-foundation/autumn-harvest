//! Command-line client for the autumn-harvest management API.

use percent_encoding::AsciiSet;
use percent_encoding::CONTROLS;

const DEFAULT_BASE_URL: &str = "http://localhost:3000/api/harvest";

/// Default for `--http-timeout-secs` (issue #1832).
const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 30;

/// Upper bound on the TCP and TLS connect phase (issue #1832).
const MAX_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Minimum idle limit between two SSE reads (issue #1832).
///
/// The server sends a keepalive every 15 s by default. So 60 s is four
/// missed keepalives, and a dead stream fails instead of hanging. A larger
/// `--http-timeout-secs` raises the limit.
const SSE_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Server-side wait of `workflow update --wait completed` when the command
/// sets no `--timeout-secs`.
const UPDATE_WAIT_DEFAULT_SECS: u64 = 30;

/// Time added to a server-side wait, so the server answers first.
const SERVER_WAIT_SLACK_SECS: u64 = 10;

/// Minimum timeout for a bulk DLQ command that writes (issue #1832).
///
/// One call acts on up to 1000 rows across all shards. A client timeout
/// does not stop the server. It only hides the result and the row counts.
const BULK_DLQ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// Characters percent-encoded when a caller-supplied value becomes one URL path
/// segment.
///
/// The URL parser that reqwest uses treats **both** `/` and `\` as path
/// separators for special (http/https) URLs. Either one would split a single
/// value into extra segments and silently retarget the request at a different
/// route. `\` also re-enables `..` traversal inside one opaque segment
/// (`payments\..\admin` resolved to `/admin/queues/admin/pause`).
///
/// `%` is here so a caller-supplied `%2e` cannot become a dot-segment. The
/// LITERAL `.`/`..` forms cannot be encoded away, so they are rejected instead.
/// See `is_url_dot_segment`.
const PATH_SEGMENT_ENCODE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}')
    .add(b'/')
    .add(b'\\');

mod agent_answer;
mod agent_demotion;
mod agent_profile;

mod agents;

/// Breaker tape: replay a traffic trace through one circuit-breaker policy.
pub mod breaker_tape;

/// Cost tape: replay a cost-signal trace through one cost hold.
pub mod cost_tape;

pub mod debounce_tape;

pub mod debug;

pub mod debug_tui;

/// Limit tape: replay a dependency capacity timeline through an adaptive limit.
pub mod limit_tape;

pub mod shed_tape;
/// Tape clock: the shared offset horizon of the replay tapes.
pub mod tape_clock;

pub mod tui;

mod admin_requests;
mod args;
mod backup_verify;
mod cells;
mod commands;
mod det_check;
mod dr;
mod error;
mod history_sample;
mod http;
mod lineage;
mod migrate;
mod output;
mod partition;
mod paths;
mod resource_commands;
mod retirement;
mod run;
mod scaffold;
mod schema_check;
mod shard;
mod stored_dag;
mod tables;
#[cfg(test)]
mod tests;
mod token;
mod version_check;
mod workflow_commands;
mod workflow_requests;
mod workflow_tables;

pub use args::ApiMethod;
pub use args::ApiRequest;
pub use args::BackupCommand;
pub use args::Cli;
pub use args::DetCheckFormat;
pub use args::DrCommand;
pub use args::DrFormat;
pub use args::HistoryExportPayloadPolicy;
pub use args::HistoryExportStateGroup;
pub use args::MigrateFormat;
pub use args::OutputFormat;
pub use args::PartitionCommand;
pub use args::ResetSignalReapply;
pub use args::ScaffoldTemplate;
pub use args::SchemaCheckFormat;
pub use args::VersionUsageStateGroup;
pub use backup_verify::BackupVerifyFormat;
pub use backup_verify::backup_verify_gate;
pub use backup_verify::backup_verify_json;
pub use backup_verify::format_backup_verify_text;
pub use backup_verify::parse_shard_targets;
pub use backup_verify::run_backup_verify;
pub use backup_verify::scratch_guard;
pub use backup_verify::scratch_guard_warning;
pub use backup_verify::validate_default_shard;
pub use det_check::det_check_gate;
pub use det_check::det_check_json;
pub use det_check::det_check_report_for_paths;
pub use det_check::det_suppressions_json;
pub use det_check::format_det_findings_text;
pub use det_check::format_det_suppressions;
pub use det_check::format_det_suppressions_list;
pub use det_check::run_det_check;
pub use dr::run_dr;
pub use error::CliError;
pub use history_sample::BundleFile;
pub use history_sample::history_sample_bundle_files;
pub use history_sample::render_history_sample_summary;
pub use http::execute;
use http::execute_request;
use http::http_client;
pub use migrate::MigrateRunTarget;
pub use migrate::format_migrate_plan_text;
pub use migrate::format_migrate_run_text;
pub use migrate::migrate_pending_gate;
pub use migrate::migrate_plan_json;
pub use migrate::migrate_run_json;
pub use migrate::migrate_target_label;
pub use migrate::normalize_sslmode;
pub use migrate::run_migrate_run;
pub use migrate::run_migrate_status;
pub use output::format_output;
pub use partition::ExpectGeneration;
pub use partition::run_partition;
use paths::parse_json_source;
use paths::path_segment;
use paths::query_encode;
pub use run::run_cli;
pub use scaffold::ScaffoldNames;
pub use scaffold::apply_substitutions;
pub use scaffold::derive_crate_ident;
pub use scaffold::derive_names;
pub use scaffold::render_minimal;
pub use scaffold::run_new;
pub use scaffold::validate_project_name;
pub use schema_check::format_schema_diff_text;
pub use schema_check::run_schema_check;
pub use schema_check::run_schema_update;
pub use schema_check::schema_diff_json;
pub use token::BootstrapToken;
pub use token::build_bootstrap_token;
pub use token::build_bootstrap_token_for_tenant;
