//! The `backup verify` post-restore drill (issue #943).

use super::error::CliError;
use autumn_harvest::backup_verify::Finding;
use autumn_harvest::backup_verify::FindingSeverity;
use autumn_harvest::backup_verify::RestoreVerifyReport;
use autumn_harvest::backup_verify::ShardTarget;
use autumn_harvest::backup_verify::VerifyOptions;
use autumn_harvest::backup_verify::VerifyStatus;
use autumn_harvest::backup_verify::dsn_targets_same_database;
use autumn_harvest::backup_verify::redact_dsn;
use autumn_harvest::backup_verify::verify_restore;
use autumn_harvest::testing::WorkflowReplayer;
use clap::ValueEnum;
use std::fmt::Write as _;

// ── harvest backup verify: post-restore resumability drill (issue #943) ─────

/// Output format for `harvest backup verify`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum BackupVerifyFormat {
    /// Human-readable operator report (default).
    #[default]
    Text,
    /// Machine-readable `RestoreVerifyReport` JSON for CI consumption.
    Json,
}

/// Parse `--shard` values into [`ShardTarget`]s.
///
/// Accepts either a bare DSN (implicitly shard `0`, the single-shard default)
/// or an explicit `<shard_id>=<dsn>` pair. Rejects an empty list and duplicate
/// shard ids, since either would make the cross-shard verdict meaningless.
///
/// # Errors
///
/// [`CliError::InvalidInput`] on an empty list, a malformed shard id, an empty
/// DSN, or a duplicated shard id.
pub fn parse_shard_targets(raw: &[String]) -> Result<Vec<ShardTarget>, CliError> {
    if raw.is_empty() {
        return Err(CliError::InvalidInput(
            "at least one --shard <DSN> (or --shard <ID>=<DSN>) is required".to_string(),
        ));
    }
    let mut seen: std::collections::BTreeSet<i32> = std::collections::BTreeSet::new();
    let mut out = Vec::with_capacity(raw.len());
    for (idx, spec) in raw.iter().enumerate() {
        let spec = spec.trim();
        // Only split on a `<digits>=` prefix. A DSN can contain `=` in its
        // query string (`?sslmode=require`). An unconditional
        // `split_once('=')` would mangle a bare DSN.
        let (shard_id, dsn) = match spec.split_once('=') {
            Some((head, tail)) if !head.is_empty() && head.chars().all(|c| c.is_ascii_digit()) => {
                let id = head.parse::<i32>().map_err(|_| {
                    CliError::InvalidInput(format!("--shard: shard id `{head}` is out of range"))
                })?;
                (id, tail)
            }
            _ => (i32::try_from(idx).unwrap_or(0), spec),
        };
        // An `ExecutionId` carries its shard as `shard & 0xFFFF`, and `0xFFFF`
        // is the reserved `ShardId::UNENCODED` sentinel. So a value outside
        // `0..=0xFFFE` does not survive the round trip. `65536` truncates to
        // `0`. Every target id read out of THIS database would then decode as
        // shard 0 and miss the supplied map. It would be written off as "on an
        // uninspected shard": an advisory, exit 0, and the supplied shard never
        // checked. Validate with the rule of the shard router so the two cannot
        // drift.
        if !autumn_harvest::shard::is_encodable_shard(autumn_harvest::ShardId::new(shard_id)) {
            return Err(CliError::InvalidInput(format!(
                "--shard: shard id `{shard_id}` cannot be encoded into an execution id \
                 (valid range is 0..={})",
                autumn_harvest::shard::MAX_ENCODABLE_SHARD
            )));
        }
        if dsn.trim().is_empty() {
            return Err(CliError::InvalidInput(format!(
                "--shard: shard {shard_id} has an empty DSN"
            )));
        }
        if !seen.insert(shard_id) {
            return Err(CliError::InvalidInput(format!(
                "--shard: shard {shard_id} was supplied more than once"
            )));
        }
        out.push(ShardTarget::new(shard_id, dsn.trim()));
    }
    Ok(out)
}

/// Validate `--default-shard` with the same rule [`parse_shard_targets`] uses
/// for `--shard`.
///
/// An out-of-range value can never match a `--shard` target. Every unencoded
/// reference would then fall to the advisory `uninspected_shard_reference`
/// path, instead of the coherence check this flag exists to enable (issue
/// #1205).
///
/// # Errors
///
/// [`CliError::InvalidInput`] when `default_shard` cannot be encoded into an
/// execution id.
pub fn validate_default_shard(default_shard: i32) -> Result<(), CliError> {
    if autumn_harvest::shard::is_encodable_shard(autumn_harvest::ShardId::new(default_shard)) {
        Ok(())
    } else {
        Err(CliError::InvalidInput(format!(
            "--default-shard: shard id `{default_shard}` cannot be encoded into an \
             execution id (valid range is 0..={})",
            autumn_harvest::shard::MAX_ENCODABLE_SHARD
        )))
    }
}

/// AC4: refuse to run against a DSN that resolves to the same database as the
/// live configuration, unless the operator explicitly acknowledges otherwise.
///
/// Comparison is on `(host, port, database)` only, so a different user or
/// password against the same database is still caught. The guard **fails
/// closed**: a DSN that cannot be parsed is treated as a match.
///
/// # Errors
///
/// [`CliError::InvalidInput`] when a target matches `live` and `ack` is false.
/// The message names the override flag and never echoes a password.
pub fn scratch_guard(dsns: &[String], live: &[String], ack: bool) -> Result<(), CliError> {
    if ack || live.is_empty() {
        return Ok(());
    }
    for dsn in dsns {
        let candidate = strip_shard_prefix(dsn);
        for l in live {
            if dsn_targets_same_database(candidate, l) {
                return Err(CliError::InvalidInput(format!(
                    "refusing to verify `{}`: it resolves to the same database as the live \
                     configuration. Restore into a scratch database first, or pass \
                     --i-know-this-is-scratch if this really is a throwaway copy.",
                    redact_dsn(candidate)
                )));
            }
        }
    }
    Ok(())
}

/// Strip an optional `<shard_id>=` prefix from a `--shard` value.
fn strip_shard_prefix(dsn: &str) -> &str {
    match dsn.split_once('=') {
        Some((head, tail)) if !head.is_empty() && head.chars().all(|c| c.is_ascii_digit()) => tail,
        _ => dsn,
    }
}

/// The stderr notice to print when the live-DSN guard could not actually
/// protect anything.
///
/// The guard is silent by design in two cases, and silence is the danger. An
/// operator who believes a safety net is engaged points the command at any
/// DSN to hand. Say so out loud instead.
///
/// * No `--live-dsn` was supplied at all — nothing was compared.
/// * `--i-know-this-is-scratch` was passed — the comparison was skipped.
///
/// Returns `None` when the guard genuinely ran against at least one live DSN.
#[must_use]
pub fn scratch_guard_warning(live: &[String], ack: bool) -> Option<String> {
    if ack {
        return Some(
            "WARNING: --i-know-this-is-scratch was passed, so the live-database guard did \
             NOT run. Nothing checked that these DSNs are scratch copies."
                .to_string(),
        );
    }
    if live.is_empty() {
        return Some(
            "WARNING: no --live-dsn was supplied (and HARVEST_DATABASE_URL is unset), so the \
             live-database guard did NOT run. Pass --live-dsn once per live shard to be \
             refused if a --shard target resolves to production."
                .to_string(),
        );
    }
    None
}

/// Serialise a restore-verification report as pretty JSON.
///
/// # Errors
///
/// [`CliError::InvalidInput`] if serialisation fails (not reachable for the
/// report's own types; guarded rather than unwrapped).
pub fn backup_verify_json(report: &RestoreVerifyReport) -> Result<String, CliError> {
    serde_json::to_string_pretty(report)
        .map_err(|e| CliError::InvalidInput(format!("failed to serialise report: {e}")))
}

/// Render a restore-verification report for a human operator.
#[must_use]
pub fn format_backup_verify_text(report: &RestoreVerifyReport) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "restore verification: {}", report.status);
    let _ = writeln!(out, "  generated at: {}", report.generated_at);
    if let Some(skew) = report.restore_point_skew_secs {
        let _ = writeln!(out, "  restore-point skew: {skew}s across shards");
    }

    let replay = &report.replay;
    if replay.verified() {
        let _ = writeln!(
            out,
            "  replay: {} sampled, {} clean, {} divergent, {} workflow-failed, \
             {} skipped (no handler), {} unreadable",
            replay.sampled,
            replay.clean,
            replay.divergent,
            replay.failed,
            replay.skipped_no_handler,
            replay.unreadable
        );
    } else if replay.unreadable > 0
        && (replay.clean > 0 || replay.divergent > 0 || replay.failed > 0)
    {
        // Distinct from the "nothing replayed" branch below. Some histories
        // DID replay here, but at least one selected for replay was never
        // read at all, so the coverage this run reports is incomplete. The
        // "register handlers" advice below does not apply. Handlers ARE
        // registered, since something replayed.
        let _ = writeln!(
            out,
            "  replay: PARTIALLY VERIFIED — {} sampled, {} clean, {} divergent, \
             {} workflow-failed, {} skipped (no handler), {} unreadable. \
             Coverage is incomplete: {} history/histories were never read, so a \
             clean verdict here does not cover them.",
            replay.sampled,
            replay.clean,
            replay.divergent,
            replay.failed,
            replay.skipped_no_handler,
            replay.unreadable,
            replay.unreadable
        );
    } else if replay.unreadable > 0 && replay.skipped_no_handler == 0 {
        // Every sample that reached this check was unreadable, and none
        // replayed at all. This is distinct from the branch below, where
        // nothing replayed because no handler was registered. Handlers may
        // well BE registered here. The "register handlers" advice would
        // send an operator chasing the wrong cause. The `history_unreadable`
        // finding above names the actual one (a malformed, legacy, or
        // newer-version payload; a missing row).
        let _ = writeln!(
            out,
            "  replay: NOT VERIFIED — {} sampled, {} unreadable, 0 replayed. Every sampled \
             history failed to read; see the history_unreadable finding above for the cause. \
             Registering workflow handlers will not fix this.",
            replay.sampled, replay.unreadable
        );
    } else if replay.unreadable > 0 {
        // Nothing replayed, for two separate reasons at once: some samples
        // were unreadable, others had no registered handler. A fleet-wide
        // merge across shards can produce this mix (issue #1410). Name both
        // counts. Registering handlers fixes only the second group.
        let _ = writeln!(
            out,
            "  replay: NOT VERIFIED — {} sampled, {} unreadable, {} skipped (no handler), \
             0 replayed. {} history/histories failed to read; see the history_unreadable \
             finding above for the cause. {} had no registered handler. Registering \
             handlers may fix part of this, not all of it.",
            replay.sampled,
            replay.unreadable,
            replay.skipped_no_handler,
            replay.unreadable,
            replay.skipped_no_handler
        );
    } else {
        let _ = writeln!(
            out,
            "  replay: NOT VERIFIED — {} sampled, {} skipped (no handler), {} unreadable. \
             Register the workflow handlers to make this drill meaningful.",
            replay.sampled, replay.skipped_no_handler, replay.unreadable
        );
    }

    for shard in &report.shards {
        if shard.reachable {
            let _ = writeln!(
                out,
                "\nshard {} ({}) — {} non-terminal execution(s)",
                shard.shard_id,
                shard.dsn,
                shard
                    .non_terminal_executions
                    .map_or_else(|| "unknown".to_string(), |n| n.to_string())
            );
        } else {
            let _ = writeln!(
                out,
                "\nshard {} ({}) — UNREACHABLE: {}",
                shard.shard_id,
                shard.dsn,
                shard.unreachable_reason.as_deref().unwrap_or("unknown")
            );
        }
        write_findings(&mut out, &shard.findings);
    }

    if !report.cross_shard.is_empty() {
        let _ = writeln!(out, "\ncross-shard");
        write_findings(&mut out, &report.cross_shard);
    }

    if report.all_findings().next().is_none() {
        let _ = writeln!(out, "\nno findings.");
    }

    let _ = write!(out, "\nverdict: {}", verdict_advice(report.status));
    out
}

fn write_findings(out: &mut String, findings: &[Finding]) {
    for f in findings {
        let more = if f.truncated { ", truncated" } else { "" };
        let _ = writeln!(
            out,
            "  [{}] {} x{}{} — {}",
            f.severity, f.class, f.count, more, f.explanation
        );
        for sample in &f.samples {
            let _ = writeln!(out, "        {sample}");
        }
        if let Some(detail) = &f.detail {
            let _ = writeln!(out, "        note: {detail}");
        }
    }
}

const fn verdict_advice(status: VerifyStatus) -> &'static str {
    match status {
        VerifyStatus::Clean => "nothing in flight; safe to start workers.",
        VerifyStatus::ResumableWithReclaim => {
            "resumable — the reclaimable findings above heal themselves once workers start."
        }
        VerifyStatus::Incoherent => {
            "DO NOT START WORKERS — the incoherent findings above are broken invariants."
        }
        VerifyStatus::Unavailable => {
            "UNDETERMINED — a shard was unreachable or a probe could not run, so coherence \
             was not actually checked. Do not start workers on the strength of this report."
        }
    }
}

/// Map a report's verdict onto the CLI's exit-code contract.
///
/// `None` means "pass" (exit `0`) for both `Clean` and `ResumableWithReclaim` —
/// a normal restore always carries reclaimable artifacts and must not fail a
/// drill. `Incoherent` exits `1`; `Unavailable` exits `2` so CI can tell
/// "determined broken" apart from "could not determine".
#[must_use]
pub fn backup_verify_gate(report: &RestoreVerifyReport) -> Option<CliError> {
    match report.status {
        VerifyStatus::Clean | VerifyStatus::ResumableWithReclaim => None,
        VerifyStatus::Incoherent => Some(CliError::RestoreIncoherent {
            findings: report
                .all_findings()
                .filter(|f| f.severity == FindingSeverity::Incoherent)
                .count(),
        }),
        VerifyStatus::Unavailable => Some(CliError::RestoreUndetermined {
            unreachable_shards: report.shards.iter().filter(|s| !s.reachable).count(),
            // Sum each finding's `count`, not the number of findings. One
            // `ProbeFailed` finding aggregates every probe that could not run
            // on that shard. Counting findings would under-report by an order
            // of magnitude and make the message far less alarming than the
            // truth.
            failed_probes: report
                .all_findings()
                .filter(|f| f.severity == FindingSeverity::Undetermined)
                .map(|f| usize::try_from(f.count).unwrap_or(usize::MAX))
                .sum(),
        }),
    }
}

/// Run `harvest backup verify` end to end.
///
/// # Errors
///
/// [`CliError::InvalidInput`] on bad arguments or a refused live DSN;
/// [`CliError::RestoreIncoherent`] / [`CliError::RestoreUndetermined`] when the
/// report fails the gate. The report itself is always printed first.
#[allow(clippy::too_many_arguments)]
pub async fn run_backup_verify(
    shards: &[String],
    live_dsn: &[String],
    ack: bool,
    format: BackupVerifyFormat,
    replay_sample: usize,
    worker_stale_secs: i64,
    probe_limit: i64,
    default_shard: i32,
) -> Result<(), CliError> {
    scratch_guard(shards, live_dsn, ack)?;
    // Say out loud when the guard could not protect anything. An operator who
    // believes a safety net is engaged points this at production. On stderr
    // so `-o json` stdout stays parseable.
    if let Some(w) = scratch_guard_warning(live_dsn, ack) {
        eprintln!("{w}");
    }
    let targets = parse_shard_targets(shards)?;
    validate_default_shard(default_shard)?;

    let options = VerifyOptions::default()
        .with_replay_sample(replay_sample)
        .with_worker_stale_secs(worker_stale_secs)
        .with_probe_limit(probe_limit)
        .with_default_shard(default_shard)
        .with_scratch_ack(ack);

    // The CLI ships no application workflow handlers, so replay coverage is
    // reported as NOT VERIFIED rather than silently claimed. An embedder that
    // wants replay coverage calls `verify_restore` from its own binary with a
    // populated `WorkflowReplayer` (see docs/runbooks/backup-restore.md).
    let replayer = WorkflowReplayer::new();
    let report = verify_restore(&targets, &options, &replayer).await;

    match format {
        BackupVerifyFormat::Text => println!("{}", format_backup_verify_text(&report)),
        BackupVerifyFormat::Json => println!("{}", backup_verify_json(&report)?),
    }

    backup_verify_gate(&report).map_or(Ok(()), Err)
}
