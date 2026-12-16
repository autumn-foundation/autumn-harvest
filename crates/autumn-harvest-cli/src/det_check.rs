//! The `det-check` determinism report (issue #778).

use super::args::DetCheckFormat;
use super::error::CliError;
use autumn_harvest::DetCheckReport;
use autumn_harvest::DetSeverity;
use autumn_harvest::check_paths;
use serde_json::json;
use std::fmt::Write as _;
use std::path::Path;
use std::path::PathBuf;

// ── det-check (issue #778) ──────────────────────────────────────────────────

/// Builds one determinism report across every requested source path.
///
/// One shared first-party helper index (issue #778) catches a cross-file
/// transitive violation, even when the two files are separate arguments (the
/// changed-files CI pattern). Directories are walked recursively. Files are
/// scanned directly. Symlinks are not followed. Overlapping arguments are
/// de-duplicated. A non-UTF-8 file mid-walk is skipped. Pure: no printing.
///
/// # Errors
/// Returns [`CliError::InvalidInput`] if a top-level path is missing or a source
/// path cannot be read.
pub fn det_check_report_for_paths(paths: &[PathBuf]) -> Result<DetCheckReport, CliError> {
    let refs: Vec<&Path> = paths.iter().map(PathBuf::as_path).collect();
    check_paths(&refs).map_err(|source| {
        CliError::InvalidInput(format!("det-check: failed to read source: {source}"))
    })
}

/// Formats one finding as `file:line:col DETxxx  (safe alternative: …)`, with a
/// trailing `[in helper `H` reached from workflow `W`]` for a transitive finding.
fn format_det_finding_line(finding: &autumn_harvest::DetFinding) -> String {
    let loc = finding.location.as_ref();
    let file = loc.map_or("<unknown>", |l| l.file.as_str());
    let line = loc.map_or(0, |l| l.line);
    let col = loc.map_or(1, |l| l.col);
    let mut out = format!(
        "{file}:{line}:{col} {}  (safe alternative: {})",
        finding.rule_id, finding.alternative
    );
    if let Some(helper) = &finding.via_helper {
        let wf = finding.workflow_name.as_deref().unwrap_or("<unknown>");
        let _ = write!(out, "  [in helper `{helper}` reached from workflow `{wf}`]");
    }
    out
}

/// Renders the findings section of a report as text, one line per finding,
/// sorted by `(file, line, col, rule_id)`.
#[must_use]
pub fn format_det_findings_text(report: &DetCheckReport) -> String {
    if report.findings.is_empty() {
        return "det-check: no findings".to_string();
    }
    let mut findings: Vec<&autumn_harvest::DetFinding> = report.findings.iter().collect();
    findings.sort_by(|a, b| det_finding_sort_key(a).cmp(&det_finding_sort_key(b)));
    let mut lines: Vec<String> = findings
        .iter()
        .map(|f| format_det_finding_line(f))
        .collect();
    let (errors, warnings) = det_check_counts(report);
    lines.push(format!(
        "det-check: {errors} hard-blocker finding(s), {warnings} warning(s)"
    ));
    lines.join("\n")
}

fn det_finding_sort_key(f: &autumn_harvest::DetFinding) -> (String, u32, u32, &'static str) {
    let loc = f.location.as_ref();
    (
        loc.map_or(String::new(), |l| l.file.clone()),
        loc.map_or(0, |l| l.line),
        loc.map_or(0, |l| l.col),
        f.rule_id,
    )
}

/// Renders the always-echoed suppression audit footer for text mode.
#[must_use]
pub fn format_det_suppressions(report: &DetCheckReport) -> String {
    if report.suppressions.is_empty() {
        return "suppressed: none".to_string();
    }
    det_sorted_suppressions(report)
        .iter()
        .map(|s| {
            format!(
                "suppressed: {}:{} {} \"{}\"",
                s.location.file, s.location.line, s.rule_id, s.reason
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Renders the `--list-suppressions` audit listing (AC6): `file:line RULEID "reason"`.
#[must_use]
pub fn format_det_suppressions_list(report: &DetCheckReport) -> String {
    if report.suppressions.is_empty() {
        return "no active suppressions".to_string();
    }
    det_sorted_suppressions(report)
        .iter()
        .map(|s| {
            format!(
                "{}:{} {} \"{}\"",
                s.location.file, s.location.line, s.rule_id, s.reason
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn det_sorted_suppressions(report: &DetCheckReport) -> Vec<&autumn_harvest::DetSuppression> {
    let mut sups: Vec<&autumn_harvest::DetSuppression> = report.suppressions.iter().collect();
    sups.sort_by(|a, b| {
        (
            a.location.file.as_str(),
            a.location.line,
            a.rule_id.as_str(),
        )
            .cmp(&(
                b.location.file.as_str(),
                b.location.line,
                b.rule_id.as_str(),
            ))
    });
    sups
}

/// Serializes the report as pretty JSON (AC2).
///
/// # Errors
/// Returns [`CliError::SerializeResponse`] if serialization fails.
pub fn det_check_json(report: &DetCheckReport) -> Result<String, CliError> {
    serde_json::to_string_pretty(report).map_err(CliError::SerializeResponse)
}

/// Serializes the report's active suppressions as pretty JSON for
/// `--list-suppressions --format json` (the audit inventory as machine-readable
/// output rather than the text listing).
///
/// # Errors
/// Returns [`CliError::SerializeResponse`] if serialization fails.
pub fn det_suppressions_json(report: &DetCheckReport) -> Result<String, CliError> {
    serde_json::to_string_pretty(&json!({ "suppressions": report.suppressions }))
        .map_err(CliError::SerializeResponse)
}

/// `(errors, warnings)` counts across a report's findings.
fn det_check_counts(report: &DetCheckReport) -> (usize, usize) {
    let errors = report
        .findings
        .iter()
        .filter(|f| matches!(f.severity, DetSeverity::Error))
        .count();
    let warnings = report.findings.len() - errors;
    (errors, warnings)
}

/// Decides whether `det-check` should gate (exit non-zero).
///
/// Gates whenever a hard-blocker finding is present, or `deny_warnings` is set
/// and any warning finding is present. Returns the error to surface, or `None`
/// to pass.
#[must_use]
pub fn det_check_gate(report: &DetCheckReport, deny_warnings: bool) -> Option<CliError> {
    let (errors, warnings) = det_check_counts(report);
    if report.has_hard_blockers() || (deny_warnings && warnings > 0) {
        Some(CliError::DetCheckFindings { errors, warnings })
    } else {
        None
    }
}

/// Runs `det-check`: merges reports for `paths`, prints findings (text or JSON)
/// or the suppression listing, and gates the exit code.
///
/// # Errors
/// Returns [`CliError::DetCheckFindings`] when the gate trips (findings are
/// already on stdout), or a read/serialize error.
pub fn run_det_check(
    paths: &[PathBuf],
    format: DetCheckFormat,
    deny_warnings: bool,
    list_suppressions: bool,
) -> Result<(), CliError> {
    let report = det_check_report_for_paths(paths)?;

    if list_suppressions {
        match format {
            DetCheckFormat::Text => println!("{}", format_det_suppressions_list(&report)),
            DetCheckFormat::Json => println!("{}", det_suppressions_json(&report)?),
        }
        return Ok(());
    }

    match format {
        DetCheckFormat::Text => {
            println!("{}", format_det_findings_text(&report));
            println!("{}", format_det_suppressions(&report));
        }
        DetCheckFormat::Json => {
            println!("{}", det_check_json(&report)?);
        }
    }

    if let Some(err) = det_check_gate(&report, deny_warnings) {
        return Err(err);
    }
    Ok(())
}
