//! The `schema` payload-schema contract gate (issue #794).

use super::args::SchemaCheckFormat;
use super::error::CliError;
use autumn_harvest::AcknowledgedBreakingChange;
use autumn_harvest::SchemaContractDiff;
use autumn_harvest::SchemaDelta;
use autumn_harvest::SchemaRole;
use autumn_harvest::WorkflowSchemaContract;
use autumn_harvest::diff_schema_contracts;
use autumn_harvest::dropped_acknowledgements;
use autumn_harvest::subject_label;
use autumn_harvest::unacknowledged_breaking;
use std::fs;
use std::path::Path;

// ── harvest schema: payload-schema contract gate (issue #794) ───────────────

/// Reads and parses a schema-contract document, naming the path on failure.
fn read_schema_contract(path: &Path) -> Result<WorkflowSchemaContract, CliError> {
    read_schema_contract_and_shape(path).map(|(contract, _)| contract)
}

/// Reads a schema-contract document, and reports whether it is a bare
/// `GET /workflows/registered` array (issue #1994).
///
/// A bare array has no activity or side-effect section, so the guard in
/// [`guard_empty_current`] needs to know the shape.
fn read_schema_contract_and_shape(path: &Path) -> Result<(WorkflowSchemaContract, bool), CliError> {
    let raw = std::fs::read_to_string(path).map_err(|e| {
        CliError::InvalidInput(format!(
            "failed to read schema contract `{}`: {e}",
            path.display()
        ))
    })?;
    let bare = raw.trim_start().starts_with('[');
    WorkflowSchemaContract::parse(&raw)
        .map(|contract| (contract, bare))
        .map_err(|e| CliError::InvalidInput(format!("`{}` is not usable: {e}", path.display())))
}

/// Renders a schema diff as `subject.role: <field> — <verdict> — <reason>`
/// lines, one per delta, plus a summary line.
///
/// The subject is a workflow name, `activity:<name>` or
/// `<workflow>/side_effect:<id>` (issue #1994).
#[must_use]
pub fn format_schema_diff_text(diff: &SchemaContractDiff) -> String {
    use std::fmt::Write as _;

    let mut out = String::new();
    for d in &diff.deltas {
        let role = d.role.map_or("*", SchemaRole::as_str);
        let field = if d.field_path.is_empty() {
            "(root)"
        } else {
            d.field_path.as_str()
        };
        // Writing into a String is infallible.
        let _ = writeln!(
            out,
            "{}.{}: {} — {} — {}",
            subject_label(d.subject, &d.workflow, d.side_effect.as_deref()),
            role,
            field,
            d.verdict.as_str(),
            d.reason
        );
    }

    // `breaking_count`, not a count of the stored deltas. The tally keeps
    // counting past the storage cap, so a truncated report still states the
    // true number.
    let breaking = diff.breaking_count;
    let total = diff.breaking_count + diff.compatible_count;
    if breaking == 0 {
        let _ = write!(
            out,
            "schema check: no breaking changes ({} compatible delta(s))",
            diff.compatible_count
        );
    } else {
        let _ = write!(
            out,
            "schema check: {breaking} breaking change(s) of {total} delta(s)"
        );
    }
    if diff.truncated {
        let _ = write!(
            out,
            "\nschema check: report TRUNCATED at {} delta(s) — the listing above is incomplete",
            diff.deltas.len()
        );
    }
    out
}

/// Serialises a schema diff as machine-readable JSON for CI.
///
/// # Errors
/// Returns [`CliError::SerializeResponse`] if serialisation fails. The input
/// parsed fine — nothing about it was invalid — so this is an output failure,
/// matching `det_check_json`.
pub fn schema_diff_json(diff: &SchemaContractDiff) -> Result<String, CliError> {
    serde_json::to_string_pretty(diff).map_err(CliError::SerializeResponse)
}

/// Runs `harvest schema check`: diffs `current` against `baseline`, prints the
/// result, and gates the exit code.
///
/// # Errors
/// Returns [`CliError::SchemaContractBreaking`] when any delta is breaking (the
/// diff is already on stdout), or an [`CliError::InvalidInput`] read/parse
/// error naming the offending path.
///
/// A **truncated** diff also fails. Past the delta cap, the report no longer
/// enumerates every difference, so a pass would be an unsupported claim.
/// Failing closed keeps "exit `0`" meaning "nothing breaking", never "nothing
/// breaking *that fit*".
pub fn run_schema_check(
    baseline: &Path,
    current: &Path,
    format: SchemaCheckFormat,
    require_current: bool,
    acknowledged_in: Option<&Path>,
) -> Result<(), CliError> {
    let base = read_schema_contract(baseline)?;
    let (cur, is_bare_registry) = read_schema_contract_and_shape(current)?;
    guard_empty_current(&base, &cur, current, is_bare_registry)?;
    let diff = diff_schema_contracts(&base, &cur);

    match format {
        SchemaCheckFormat::Text => println!("{}", format_schema_diff_text(&diff)),
        SchemaCheckFormat::Json => println!("{}", schema_diff_json(&diff)?),
    }

    if diff.truncated {
        return Err(CliError::InvalidInput(format!(
            "schema diff truncated at {} delta(s): the report is incomplete, so it \
             cannot certify that nothing is breaking. Split the change into smaller \
             steps, or regenerate the baseline with `harvest schema update`.",
            diff.deltas.len()
        )));
    }

    // Escape-hatch mode: a breaking delta is allowed, but only when THIS
    // revision of the artifact records why. Without it, a hand-edit of the
    // artifact sidesteps the refusal to absorb a break. The ordinary check
    // stays clean and the change goes unrecorded.
    if let Some(ack_path) = acknowledged_in {
        let head = read_schema_contract(ack_path)?;
        // An INDEPENDENT check, not a precondition of the coverage one. A
        // retargeted record covers the delta, so coverage passes and only this
        // notices the rewrite. Reported first, because it is the root cause
        // when both fire. The remedy also differs: restore the record and
        // append, instead of recording this break. Hence its own error type.
        //
        // The head artifact is loaded here. `diff_schema_contracts` only saw
        // `base` and `current`, so it never inspected its reasons. The
        // coverage check below already refuses to let a blank record cover
        // anything. Reporting it here names the root cause. Otherwise the
        // operator sees "nothing acknowledges this" beside a record that
        // plainly exists.
        let blank: Vec<&AcknowledgedBreakingChange> = head
            .acknowledged_breaking_changes
            .iter()
            .filter(|a| a.reason.trim().is_empty())
            .collect();
        if !blank.is_empty() {
            return Err(CliError::InvalidInput(format!(
                "{} acknowledgement record(s) in {} record no justification; an \
                 acknowledgement without a reason is a rubber stamp:\n{}",
                blank.len(),
                ack_path.display(),
                format_dropped(&blank)
            )));
        }
        let dropped = dropped_acknowledgements(&base, &head);
        if !dropped.is_empty() {
            return Err(CliError::SchemaContractAuditLogRewritten {
                dropped: dropped.len(),
                detail: format_dropped(&dropped),
            });
        }
        let missing = unacknowledged_breaking(&diff, &base, &head);
        if !missing.is_empty() {
            return Err(CliError::SchemaContractUnacknowledged {
                missing: missing.len(),
                detail: format_unacknowledged(&missing),
            });
        }
        return Ok(());
    }

    // `breaking_count` is the authoritative tally of the differ, not a count of
    // the *stored* deltas. It stays correct where storage is capped, so a
    // breaking change is never dropped.
    if diff.has_breaking() {
        return Err(CliError::SchemaContractBreaking {
            breaking: diff.breaking_count,
        });
    }

    // The differ only looks at `workflows`, so it does not compare regenerated
    // METADATA. A hand-edit to it survives every check above. That matters.
    // `compatibility` is the machine-readable claim about WHICH rules this gate
    // implements. An artifact that advertises `pattern` as analysed would
    // promise a guarantee no code provides. `description` is the same claim in
    // prose. `schema update` regenerates both. So a match with the freshly
    // generated contract costs nothing legitimate.
    //
    // Two siblings are deliberately NOT compared here. `version` records which
    // BUILD produced the artifact, not what the gate checks. A check on it
    // would force a regeneration on every crate version bump for no safety
    // gain. `contract_version` needs no check at all. `parse` refuses
    // a value this build does not implement. It also refuses a legacy `1` that
    // carries activity or side-effect content (issue #1994). `parse` rebuilds
    // `workflows`, `activities`, `side_effects` and `coverage` from the entries.
    //
    // Reported before the delta staleness below, because it is the stronger
    // claim. A stale schema means the artifact is behind. A doctored ruleset
    // means it is lying.
    if require_current {
        let stale: Vec<&str> = [
            ("description", base.description != cur.description),
            ("compatibility", base.compatibility != cur.compatibility),
        ]
        .into_iter()
        .filter_map(|(name, differs)| differs.then_some(name))
        .collect();
        if !stale.is_empty() {
            return Err(CliError::InvalidInput(format!(
                "the checked-in baseline's regenerated metadata does not match this build: {}. \
                 That metadata is the artifact's own description of WHICH rules this gate \
                 implements, so a stale or hand-edited value advertises a guarantee the checker \
                 does not provide. Regenerate it with `harvest schema update`.",
                stale.join(", ")
            )));
        }
    }

    // Checked AFTER the breaking verdict so a break is always reported as a
    // break. Staleness is the milder finding. Reported first, it would bury
    // the severe one behind "run schema update".
    if require_current && !diff.deltas.is_empty() {
        return Err(CliError::InvalidInput(format!(
            "the checked-in baseline is not current: {} unabsorbed compatible delta(s). \
             A baseline allowed to lag records what was deployed some time ago while \
             this gate reads it as what was deployed last — so a field added in one \
             release and removed in the next is invisible, even though replay of data \
             written in between fails. Regenerate it with `harvest schema update`.",
            diff.deltas.len()
        )));
    }
    Ok(())
}

/// One line per unrecorded break, in the same shape as the ordinary report.
fn format_unacknowledged(missing: &[&SchemaDelta]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    for d in missing {
        let role = d
            .role
            .map_or_else(String::new, |r| format!(".{}", r.as_str()));
        let _ = writeln!(
            out,
            "  {}{role}{}: {} — {}",
            subject_label(d.subject, &d.workflow, d.side_effect.as_deref()),
            d.field_path,
            d.change.as_str(),
            d.reason
        );
    }
    out
}

/// One line per vanished record, naming what it used to cover.
fn format_dropped(dropped: &[&AcknowledgedBreakingChange]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    for a in dropped {
        let role = a
            .role
            .map_or_else(String::new, |r| format!(".{}", r.as_str()));
        let _ = writeln!(
            out,
            "  {}{role}{}: {} — recorded as {:?}",
            subject_label(a.subject, &a.workflow, a.side_effect.as_deref()),
            a.field_path,
            a.change.as_str(),
            a.reason
        );
    }
    out
}

/// Refuses a `--current` that publishes nothing against a non-empty baseline.
///
/// An empty contract is almost always a broken *producer*, not a deliberate
/// mass deletion. Examples are a `dump-schema-contract` binary that forgot
/// `.workflows(…)`, a `curl` that captured an error body, or a truncated
/// redirect. A literal diff is technically correct: every workflow "removed",
/// every schema "unpublished". But it buries the real cause under N breaking
/// deltas. It invites the author to use `--acknowledge`. That would overwrite
/// the baseline with nothing and disarm the gate permanently.
///
/// Deleting every workflow at once is legitimate but very rare. For that case,
/// regenerate the baseline directly. In exchange, the common case gets a clear
/// diagnosis.
fn guard_empty_current(
    base: &WorkflowSchemaContract,
    cur: &WorkflowSchemaContract,
    current: &Path,
    is_bare_registry: bool,
) -> Result<(), CliError> {
    if cur.workflows.is_empty() && !base.workflows.is_empty() {
        return Err(CliError::InvalidInput(format!(
            "`{}` publishes no workflows at all, but the baseline has {}. This is almost always \
             a broken schema dump (a producer that registered no workflows, or a captured error \
             body) rather than a deliberate deletion of every workflow — refusing to diff it so \
             the real cause is not buried under {} `removed` verdicts. Check the producer, or \
             regenerate the baseline directly if the emptiness is intended.",
            current.display(),
            base.workflows.len(),
            base.workflows.len()
        )));
    }
    // A bare `GET /workflows/registered` array has no activity or side-effect
    // section (issue #1994). Diffed as is, it reports every one as removed and
    // buries the real cause. A generated contract that drops a section is not
    // refused here: each removal is then a delta of its own.
    if !is_bare_registry {
        return Ok(());
    }
    let missing: Vec<(&str, usize)> = [
        ("activities", base.activities.len(), cur.activities.len()),
        (
            "side effects",
            base.side_effects.len(),
            cur.side_effects.len(),
        ),
    ]
    .into_iter()
    .filter(|&(_, in_base, in_cur)| in_base > 0 && in_cur == 0)
    .map(|(section, in_base, _)| (section, in_base))
    .collect();
    if !missing.is_empty() {
        let sections: Vec<&str> = missing.iter().map(|&(section, _)| section).collect();
        let counts: Vec<String> = missing
            .iter()
            .map(|(section, n)| format!("{section} ({n})"))
            .collect();
        return Err(CliError::InvalidInput(format!(
            "`{}` is a bare `GET /workflows/registered` body, so it publishes no {}, but the \
             baseline has {}. Generate `--current` with \
             `WorkflowSchemaContract::with_activities` and `with_side_effects` instead.",
            current.display(),
            sections.join(" and "),
            counts.join(" and ")
        )));
    }
    Ok(())
}

/// Writes the regenerated baseline without ever leaving a truncated file behind.
///
/// `fs::write` truncates the target *before* writing. An interrupted run (a
/// full disk, a killed CI step, a `^C`) can destroy a checked-in baseline. It
/// leaves a half-written one in the working tree, and the next `schema check`
/// diffs against garbage. A sibling temp file, `rename`d over the target,
/// makes the replacement atomic on POSIX. The baseline is either the old bytes
/// or the new bytes, never a prefix of the new ones.
///
/// The temp file is a sibling (not `/tmp`) so the rename stays within one
/// filesystem, and is removed on any failure path.
fn write_baseline_atomically(baseline: &Path, contents: &str) -> Result<(), CliError> {
    let wrap = |e: std::io::Error| {
        CliError::InvalidInput(format!(
            "failed to write schema contract `{}`: {e}",
            baseline.display()
        ))
    };

    let dir = baseline.parent().unwrap_or_else(|| Path::new("."));
    let stem = baseline
        .file_name()
        .map_or_else(|| "schema-contract".into(), |n| n.to_string_lossy());
    let tmp = dir.join(format!(".{stem}.tmp-{}", std::process::id()));

    if let Err(e) = fs::write(&tmp, contents) {
        drop(fs::remove_file(&tmp));
        return Err(wrap(e));
    }
    if let Err(e) = fs::rename(&tmp, baseline) {
        drop(fs::remove_file(&tmp));
        return Err(wrap(e));
    }
    Ok(())
}

/// Runs `harvest schema update`: rewrites `baseline` from `current`.
///
/// A breaking delta is refused unless `acknowledge` records why it is safe. The
/// justification is written into the artifact, so it is visible in the
/// checked-in diff and never silent.
///
/// # Errors
/// Returns [`CliError::InvalidInput`] when a read, parse, refusal or write
/// fails. Refusal messages name `--acknowledge` explicitly.
pub fn run_schema_update(
    baseline: &Path,
    current: &Path,
    acknowledge: Option<&str>,
    recorded_in: Option<&str>,
) -> Result<(), CliError> {
    let base = read_schema_contract(baseline)?;
    let (cur, is_bare_registry) = read_schema_contract_and_shape(current)?;
    // Refuse here too: `update` is the path that would OVERWRITE the baseline
    // with the empty document and disarm the gate for every later run.
    guard_empty_current(&base, &cur, current, is_bare_registry)?;
    let diff = diff_schema_contracts(&base, &cur);

    // The core recomputes the diff internally and accepts none from here. It
    // is a pure function of the same two inputs, so it cannot disagree. The
    // API cannot be fed a diff computed from *different* contracts. That would
    // write acknowledgement records for deltas that were never inspected.
    let updated = acknowledge
        .map_or_else(
            || base.compatible_update(&cur),
            |reason| base.acknowledged_update(&cur, reason, recorded_in),
        )
        .map_err(|e| CliError::InvalidInput(e.to_string()))?;

    let json = updated
        .to_json_pretty()
        .map_err(|e| CliError::InvalidInput(e.to_string()))?;
    write_baseline_atomically(baseline, &json)?;

    // The true tallies, not `deltas.len()`: the stored listing is capped at
    // `MAX_DELTAS` but the counts keep counting, so a large update still
    // reports honestly.
    let breaking = diff.breaking_count;
    let total = diff.breaking_count + diff.compatible_count;
    println!(
        "schema baseline updated: {total} delta(s) recorded, {breaking} acknowledged as breaking"
    );
    Ok(())
}
