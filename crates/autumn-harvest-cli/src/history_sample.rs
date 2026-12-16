//! The `history sample` bundle writer and its summary.

use super::args::Cli;
use super::commands::Commands;
use super::commands::HistoryCommand;
use super::error::CliError;
use serde_json::Value;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

pub fn history_output_file(cli: &Cli) -> Option<&Path> {
    match &cli.command {
        Commands::History {
            command:
                HistoryCommand::Export { output_file, .. }
                | HistoryCommand::ExportBatch { output_file, .. },
        } => output_file.as_deref(),
        _ => None,
    }
}

// ── replay-drift sample bundle (issue #798) ─────────────────────────────────

pub fn history_sample_output_dir(cli: &Cli) -> Option<&Path> {
    match &cli.command {
        Commands::History {
            command: HistoryCommand::ExportSample { output_dir, .. },
        } => Some(output_dir.as_path()),
        _ => None,
    }
}

/// One file to write into the replay bundle.
#[derive(Debug, PartialEq, Eq)]
pub struct BundleFile {
    /// File name, relative to the bundle directory.
    pub name: String,
    /// Serialized JSON contents.
    pub contents: String,
}

/// Split a sample-export response into the files that make up a replay bundle.
///
/// Pure: no filesystem access, so the naming, manifest placement, and
/// collision handling are unit-testable without a temp directory.
///
/// The manifest is written under the reserved
/// [`SampleManifest::FILE_NAME`](autumn_harvest::replay_sample::SampleManifest::FILE_NAME)
/// so `replay_bundle` reads it as coverage instead of trying to replay it as a
/// fixture.
///
/// # Errors
/// Returns [`CliError::InvalidInput`] when the response is not a sample-export
/// body (missing `exports` array or `manifest` object). A silently-empty
/// bundle would let a CI gate pass or fail for the wrong reason.
pub fn history_sample_bundle_files(response: &Value) -> Result<Vec<BundleFile>, CliError> {
    let exports = response
        .get("exports")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            CliError::InvalidInput(
                "sample export response is missing an `exports` array".to_string(),
            )
        })?;
    let manifest = response.get("manifest").filter(|value| value.is_object());
    let Some(manifest) = manifest else {
        return Err(CliError::InvalidInput(
            "sample export response is missing a `manifest` object".to_string(),
        ));
    };

    let mut files = Vec::with_capacity(exports.len() + 1);
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (index, export) in exports.iter().enumerate() {
        let workflow_name = export
            .get("workflow_name")
            .and_then(Value::as_str)
            .unwrap_or("workflow");
        let execution_id = export
            .get("execution_id")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let mut name =
            autumn_harvest::replay_sample::fixture_file_name(workflow_name, execution_id);
        // Sanitization can, in principle, map two distinct names onto one file.
        // Overwriting would silently shrink the bundle and make the gate verify
        // fewer fixtures than the manifest claims, so disambiguate instead.
        if !seen.insert(name.clone()) {
            name = format!("{index}-{name}");
            seen.insert(name.clone());
        }
        files.push(BundleFile {
            name,
            contents: serde_json::to_string_pretty(export).map_err(|error| {
                CliError::InvalidInput(format!("failed to serialize sample fixture: {error}"))
            })?,
        });
    }

    files.push(BundleFile {
        name: autumn_harvest::replay_sample::SampleManifest::FILE_NAME.to_string(),
        contents: serde_json::to_string_pretty(manifest).map_err(|error| {
            CliError::InvalidInput(format!("failed to serialize sample manifest: {error}"))
        })?,
    });
    Ok(files)
}

/// Render the operator-facing coverage table for a sample export.
///
/// Pure and separate from the write so the "how much of the fleet did this
/// verify?" answer (AC2) is testable without touching disk.
#[must_use]
pub fn render_history_sample_summary(response: &Value, dir: &Path) -> String {
    let manifest = response.get("manifest");
    let status = manifest
        .and_then(|manifest| manifest.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let sampled_total = manifest
        .and_then(|manifest| manifest.get("sampled_total"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let in_flight_total = manifest
        .and_then(|manifest| manifest.get("in_flight_total"))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let mut out = String::new();
    let _ = writeln!(
        out,
        "wrote {sampled_total} fixture(s) to {} (coverage: {status})",
        dir.display()
    );
    let _ = writeln!(
        out,
        "sampled {sampled_total} of {in_flight_total} in-flight execution(s)"
    );

    if let Some(rows) = manifest
        .and_then(|manifest| manifest.get("per_workflow"))
        .and_then(Value::as_array)
        && !rows.is_empty()
    {
        out.push_str("\nWORKFLOW                                 SAMPLED  IN FLIGHT  TRUNCATED\n");
        for row in rows {
            let name = row
                .get("workflow_name")
                .and_then(Value::as_str)
                .unwrap_or("-");
            let sampled = row.get("sampled").and_then(Value::as_u64).unwrap_or(0);
            let total = row
                .get("in_flight_total")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let truncated = if sampled < total { "yes" } else { "no" };
            let _ = writeln!(out, "{name:<40} {sampled:>7}  {total:>9}  {truncated}");
        }
    }

    // A partial sample is a lower bound: an operator must not read a green gate
    // over it as "the whole fleet replays clean".
    if status != "complete" {
        out.push_str("\nWARNING: shard coverage is ");
        out.push_str(status);
        out.push_str("; this bundle is a LOWER BOUND on the in-flight fleet.\n");
        if let Some(unavailable) = manifest
            .and_then(|manifest| manifest.get("unavailable_shards"))
            .and_then(Value::as_array)
        {
            for shard in unavailable {
                if let Some(reason) = shard.as_str() {
                    let _ = writeln!(out, "  unavailable: {reason}");
                }
            }
        }
    }
    if sampled_total < in_flight_total {
        out.push_str(
            "NOTE: the sample is truncated; a clean gate verifies the SAMPLE, not the fleet.\n",
        );
    }
    // Distinct from the NOTE above, and an operator acts on the distinction.
    // That one reports the *intended* truncation of sampling `per_workflow`
    // out of a larger population. This one reports an *unplanned* resource
    // limit. Raising `--per-workflow` would make this strictly worse.
    if manifest
        .and_then(|manifest| manifest.get("truncated_by_size"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        out.push_str(
            "\nWARNING: the export stopped early on the response byte budget, so this bundle \
             is SMALLER than the sample you asked for. Narrow the export (fewer states, a \
             single --shard-id, a lower --max-bytes) rather than raising --per-workflow.\n",
        );
    }

    // A candidate the sample SELECTED but the export could not fetch. Reported
    // separately from the byte-budget cut above because the fix differs: this
    // one is per-document (`--max-bytes`), that one is request-wide. Both make
    // the bundle a subset of the chosen slice, and both make the gate exit 2.
    let dropped = manifest
        .and_then(|manifest| manifest.get("export_failures"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if dropped > 0 {
        let _ = write!(
            out,
            "\nWARNING: the export could not fetch {dropped} candidate(s) the sample \
             selected (over --max-bytes, or an unreadable shard), so this bundle is a \
             BIASED subset — biased against the largest histories, which are the \
             longest-running and the most likely to span your change. The replay gate \
             will refuse it (exit 2). Raise --max-bytes, or narrow the sample until \
             every selected candidate fits.\n",
        );
    }

    // The replay gate refuses a redacted bundle. Redaction rewrites the
    // activity inputs that replay compares against, so every fixture would
    // report a false divergence. The CLI default is `redacted`, so an operator
    // who omits the flag writes an unusable bundle. Say so at write time, not
    // later as an exit-2 wall of BLOCKED lines.
    if bundle_is_redacted(response) {
        out.push_str(
            "\nWARNING: this bundle was exported with --payload-policy redacted, which the \
             replay-drift gate REFUSES (redaction rewrites the activity inputs replay compares \
             against). Re-export with `--payload-policy full`, and treat the result as \
             production data.\n",
        );
    }
    out
}

/// Whether `response` declares a redacted payload policy.
///
/// Reads the response's own top-level `payload_policy`, which the sample-export
/// route echoes back from the request. That is authoritative and present even
/// when `exports` is empty, so it beats sniffing the individual fixtures.
///
/// Absent or unrecognized reads as *not* redacted. A legacy response or a
/// future policy value must never warn about a bundle the gate would replay.
pub fn bundle_is_redacted(response: &Value) -> bool {
    response.get("payload_policy").and_then(Value::as_str) == Some("redacted")
}

/// Write a replay bundle to `dir`, returning the operator summary.
///
/// # Errors
/// Returns [`CliError::WriteOutput`] when the directory or a fixture cannot be
/// written, or [`CliError::InvalidInput`] when the response is not a
/// sample-export body.
pub fn write_history_sample_bundle(response: &Value, dir: &Path) -> Result<String, CliError> {
    let files = history_sample_bundle_files(response)?;
    fs::create_dir_all(dir).map_err(|source| CliError::WriteOutput {
        path: dir.display().to_string(),
        source,
    })?;
    clear_stale_bundle(dir)?;
    for file in &files {
        let path = dir.join(&file.name);
        fs::write(&path, &file.contents).map_err(|source| CliError::WriteOutput {
            path: path.display().to_string(),
            source,
        })?;
    }
    Ok(render_history_sample_summary(response, dir))
}

/// Remove a previous bundle's fixtures from `dir` so a re-export replaces it.
///
/// A fixture's file name embeds its execution id. So a re-export does not
/// overwrite the fixtures of the previous run; it accumulates on top of them.
/// The manifest has a fixed name and *is* overwritten. The manifest then
/// counts the sample of this run, but the directory holds the fixtures of every
/// run. `replay_bundle` walks every `*.json` it finds. The gate would verify
/// executions that finished hours ago, with coverage numbers that never
/// described them.
///
/// Scoped narrowly, because this deletes files in a path the caller chose:
/// * A top-level manifest **that is a regular file** must be present. It is
///   the marker of a directory this CLI wrote. A directory holding `*.json`
///   with no such manifest is somebody else's and is **refused**, not
///   cleaned. `--output-dir .` must never eat the files of a user who
///   mistyped a path.
/// * Every `*.json` entry the gate would replay is removed, at **any depth**,
///   as a regular file or a **symlink**. For a link, the link is removed,
///   never the file it points at. The predicate mirrors
///   `testing::collect_json_files`. If the two walks disagree about what is a
///   fixture, a leftover entry is replayed against the fresh manifest. It is
///   then reported as drift the candidate never caused.
/// * Directories and every non-`.json` file are left alone.
///
/// # Errors
/// [`CliError::InvalidInput`] when `dir` holds JSON that is not a Harvest
/// bundle; [`CliError::WriteOutput`] when an entry cannot be read or removed.
fn clear_stale_bundle(dir: &Path) -> Result<(), CliError> {
    let manifest_name = autumn_harvest::replay_sample::SampleManifest::FILE_NAME;
    let mut json_entries = Vec::new();
    let mut has_manifest = false;

    // Walk exactly what the gate replays. `testing::collect_json_files`
    // DESCENDS SUBDIRECTORIES. A top-level-only clean would leave a nested
    // fixture in place, and the gate would still replay it. The new manifest
    // describes only the fresh top-level fixtures, so the stale nested one
    // surfaces as unrelated drift. This function exists to prevent that false
    // verdict. So the two walks must agree on depth and on the extension.
    let mut dirs_to_visit = vec![dir.to_path_buf()];
    while let Some(current) = dirs_to_visit.pop() {
        let at_top_level = current == dir;
        let entries = fs::read_dir(&current).map_err(|source| CliError::WriteOutput {
            path: current.display().to_string(),
            source,
        })?;
        for entry in entries {
            let entry = entry.map_err(|source| CliError::WriteOutput {
                path: current.display().to_string(),
                source,
            })?;
            let path = entry.path();
            // `file_type` does not follow symlinks, so a symlinked directory is
            // neither descended nor mistaken for a file.
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                dirs_to_visit.push(path);
                continue;
            }
            // Deliberately NOT `is_file()`. `testing::collect_json_files`
            // decides what the GATE replays with the predicate "not a directory
            // and ends in `.json`". A SYMLINK satisfies it. A regular-file check
            // here would leave a linked fixture for the replay walk. The fresh
            // manifest describes the sample of this run, but the directory
            // still holds one of a previous run. The stale fixture surfaces as
            // unrelated drift on an unchanged candidate.
            //
            // Containment depends on it too. `fs::write` FOLLOWS a symlink. A
            // leftover link can have the name of a fixture about to be written.
            // That write then goes outside the directory the operator named.
            // Clearing the link first keeps the replace inside `--output-dir`.
            // `fs::remove_file` removes the LINK, never the file it points at.
            let is_manifest = entry.file_name().to_string_lossy() == manifest_name;
            if is_manifest && kind.is_file() {
                // Only a TOP-LEVEL manifest marks this directory as a CLI
                // bundle. A nested one is a skipped file. The replay walk
                // excludes the reserved name at any depth, so it is never
                // replayed and never needs deleting.
                //
                // The MARKER must be a regular file, not merely a `.json`
                // entry. That rule is stricter than for the fixtures, because
                // the marker AUTHORIZES deleting the contents of this
                // directory. A *linked* manifest is no evidence that this CLI
                // wrote the directory. It falls through to the `.json` branch
                // below and blocks the replace. That also keeps the manifest
                // write contained, since this name is about to get `fs::write`.
                if at_top_level {
                    has_manifest = true;
                }
                continue;
            }
            if path.extension().and_then(std::ffi::OsStr::to_str) == Some("json") {
                json_entries.push(path);
            }
        }
    }

    if json_entries.is_empty() {
        return Ok(());
    }
    if !has_manifest {
        return Err(CliError::InvalidInput(format!(
            "{} already contains {} .json file(s) but no {manifest_name}, so it is \
             not a bundle written by this command. Refusing to overwrite it — \
             point --output-dir at an empty or previously-exported directory.",
            dir.display(),
            json_entries.len(),
        )));
    }

    for path in json_entries {
        fs::remove_file(&path).map_err(|source| CliError::WriteOutput {
            path: path.display().to_string(),
            source,
        })?;
    }
    Ok(())
}
