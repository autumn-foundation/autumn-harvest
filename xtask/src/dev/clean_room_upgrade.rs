//! `cargo xtask dev clean-room-upgrade`: the clean-room run of the upgrade
//! journey (Onramp harness).
//!
//! The first-run harness, `clean-room-getting-started`, pastes the current
//! docs. An upgrading user starts from code that the docs of an older release
//! told them to write. This command measures that path.
//!
//! The steps:
//!
//! 1. `extract`: paste Chapters 1 and 2 as they read at the tag `--from`.
//!    The paste is the same as the first-run harness.
//! 2. `check-from`: run `cargo check` against crates.io. This proves the
//!    starting point builds before any upgrade step.
//! 3. `bump`: apply the dependency block of the upgrade guide of this
//!    checkout, `docs/upgrading/<version>.md`. Each `name = ...` line of that
//!    block replaces the line of the same name in the pasted manifest.
//! 4. `check-to`: run `cargo check` again, with no other edit.
//! 5. `verify-version`: read `cargo metadata`. The step fails unless
//!    `autumn-harvest` resolved to the version of this checkout.
//!
//! A failure at step 4 means that the guide misses a change that the first
//! two chapters hit. Step 5 catches a bump that resolved to an older release.
//!
//! The command needs the tag in the local clone. A shallow clone fetches it
//! with `git fetch origin tag <tag>`. The target version must be on
//! crates.io, so run the command after a release, against the previous tag.
//!
//! Usage: `cargo xtask dev clean-room-upgrade --from TAG [--log FILE]`.
//!
//! Exit code: 0 when every step passes, 1 otherwise, 2 for a usage error.

use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use regex::{NoExpand, Regex};
use smop::prelude::*;

use super::clean_room_getting_started::{Steps, blocks, paste, step_cargo};
use crate::util::repo_root;

const CH1: &str = "docs/getting-started/01-project-skeleton.md";
const CH2: &str = "docs/getting-started/02-first-workflow.md";

/// Arguments of `cargo xtask dev clean-room-upgrade`.
#[derive(Debug, Args)]
pub struct Args {
    /// The release tag whose Chapters 1 and 2 give the starting code, such
    /// as `v0.10.0`.
    #[arg(long = "from")]
    pub from: String,
    /// The TSV step log. The default is a file in the temporary work
    /// directory.
    #[arg(long)]
    pub log: Option<String>,
}

/// Reads `path` as it is at `tag` in the clone at `repo`.
///
/// # Errors
///
/// Returns a message that names the fetch command when git cannot read it.
fn read_at_tag(repo: &Path, tag: &str, path: &str) -> Result<String> {
    let output = Command::new("git")
        .current_dir(repo)
        .args(["show", &format!("{tag}:{path}")])
        .output()
        .context("cannot run git")?;
    ensure!(
        output.status.success(),
        "cannot read {path} at {tag}: {}. A shallow clone needs `git fetch origin tag {tag}`.",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    let text = String::from_utf8(output.stdout).context("the chapter is not UTF-8")?;
    Ok(text.replace("\r\n", "\n").replace('\r', "\n"))
}

/// Returns the version of `[workspace.package]` in the root manifest.
fn workspace_version(repo: &Path) -> Result<String> {
    let text = std::fs::read_to_string(repo.join("Cargo.toml"))
        .context("cannot read the root Cargo.toml")?;
    let table: toml::Table = text.parse().context("the root Cargo.toml does not parse")?;
    table
        .get("workspace")
        .and_then(|w| w.get("package"))
        .and_then(|p| p.get("version"))
        .and_then(toml::Value::as_str)
        .map(str::to_owned)
        .context("the root Cargo.toml has no [workspace.package] version")
}

/// Returns the first TOML block of `guide` that names `autumn-harvest-plugin`.
///
/// Every upgrade guide since 0.9.0 keeps the dependency bump in one such
/// block, under the heading "Bump the Harvest crates".
pub fn bump_block(guide: &str) -> Result<Option<String>> {
    Ok(blocks(guide)?
        .into_iter()
        .filter(|(lang, _)| lang == "toml")
        .map(|(_, body)| body)
        .find(|body| {
            body.lines()
                .any(|l| l.starts_with("autumn-harvest-plugin ="))
        }))
}

/// Applies each `name = value` line of `bump` to `manifest`.
///
/// A line of the same name in `manifest` is replaced whole. A table header
/// in `bump`, such as `[dependencies]`, is skipped.
///
/// # Errors
///
/// Returns the name of a dependency that the manifest does not hold exactly
/// once. The guide then tells the user to bump a line that they do not have.
pub fn apply_bump(manifest: &str, bump: &str) -> Result<String> {
    let entry = Regex::new(r"^([A-Za-z0-9_-]+) = ")?;
    let mut text = manifest.to_owned();
    for line in bump.lines() {
        let Some(found) = entry.captures(line) else {
            continue;
        };
        let name = &found[1];
        let old = Regex::new(&format!(r"(?m)^{} = .*$", regex::escape(name)))?;
        let count = old.find_iter(&text).count();
        ensure!(
            count == 1,
            "the guide bumps `{name}`, but the manifest names it {count} time(s)"
        );
        text = old.replace(&text, NoExpand(line)).into_owned();
    }
    Ok(text)
}

/// Returns the version of the registry package `name` in the JSON of
/// `cargo metadata`.
pub fn resolved_version(metadata: &str, name: &str) -> Result<Option<String>> {
    let meta: serde_json::Value =
        serde_json::from_str(metadata).context("cargo metadata printed no JSON")?;
    let packages = meta["packages"]
        .as_array()
        .context("cargo metadata has no packages")?;
    Ok(packages
        .iter()
        .find(|p| p["name"].as_str() == Some(name) && !p["source"].is_null())
        .and_then(|p| p["version"].as_str())
        .map(str::to_owned))
}

/// Runs `cargo xtask dev clean-room-upgrade`.
#[expect(
    clippy::needless_pass_by_value,
    reason = "every command takes its `Args` by value, so each dispatch arm has one shape"
)]
pub fn run(args: Args) -> Result<ExitCode> {
    let repo = repo_root();
    let version = workspace_version(&repo)?;
    let guide_path = repo.join(format!("docs/upgrading/{version}.md"));
    let work = smop::fs::temp_dir()?;
    let log = args
        .log
        .clone()
        .filter(|file| !file.is_empty())
        .unwrap_or_else(|| work.path().join("steps.tsv").display().to_string());
    if File::create(&log)
        .and_then(|mut file| file.write_all(b"step\texit\tseconds\tcommand\n"))
        .is_err()
    {
        eprintln!("cannot create the log file: {log}");
        return Ok(ExitCode::from(2));
    }
    let mut steps = Steps {
        work: work.path().to_path_buf(),
        log: PathBuf::from(&log),
        count: 0,
        failures: 0,
        seconds: 0,
    };
    let krate = work.path().join("crate");
    std::fs::create_dir_all(krate.join("src")).context("cannot create the crate")?;
    let manifest = krate.join("Cargo.toml");
    let tag = args.from.as_str();

    let extract = format!("extract {CH1} {CH2} at {tag} into {}", krate.display());
    let mut ok = steps.record("extract", &extract, |_| {
        let pasted = paste(
            &read_at_tag(&repo, tag, CH1)?,
            &read_at_tag(&repo, tag, CH2)?,
        )?;
        std::fs::write(&manifest, &pasted.cargo_toml)?;
        std::fs::write(krate.join("src/main.rs"), &pasted.main_rs)?;
        Ok(())
    })?;
    ok = ok
        && steps.command(
            "check-from",
            step_cargo(&repo, &krate).args(["check", "--quiet", "--message-format=short"]),
        )?;
    let bump = format!("apply the dependency block of {}", guide_path.display());
    ok = ok
        && steps.record("bump", &bump, |_| {
            let guide = std::fs::read_to_string(&guide_path)
                .with_context(|| format!("cannot read {}", guide_path.display()))?;
            let block = bump_block(&guide)?.with_context(|| {
                format!(
                    "{} has no TOML block that names autumn-harvest-plugin",
                    guide_path.display()
                )
            })?;
            let text = std::fs::read_to_string(&manifest)?;
            std::fs::write(&manifest, apply_bump(&text, &block)?)?;
            Ok(())
        })?;
    ok = ok
        && steps.command(
            "check-to",
            step_cargo(&repo, &krate).args(["check", "--quiet", "--message-format=short"]),
        )?;
    if ok {
        steps.record(
            "verify-version",
            "cargo metadata --format-version=1",
            |out| {
                let output = step_cargo(&repo, &krate)
                    .args(["metadata", "--format-version=1"])
                    .stderr(out.try_clone().context("cannot share the step output")?)
                    .output()
                    .context("cannot run cargo metadata")?;
                ensure!(
                    output.status.success(),
                    "cargo metadata failed: {}",
                    output.status
                );
                let found =
                    resolved_version(&String::from_utf8_lossy(&output.stdout), "autumn-harvest")?;
                ensure!(
                    found.as_deref() == Some(version.as_str()),
                    "autumn-harvest resolved to {found:?}, expected {version}"
                );
                Ok(())
            },
        )?;
    }

    println!(
        "clean-room mode=upgrade from={tag} to={version} steps={} failures={} seconds={} log={log}",
        steps.count, steps.failures, steps.seconds
    );
    let text = std::fs::read(&log).with_context(|| format!("cannot read {log}"))?;
    std::io::stdout()
        .write_all(&text)
        .context("cannot print the log")?;
    drop(work);
    Ok(crate::util::gate_exit(steps.failures == 0 && ok))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MANIFEST: &str = "[package]\nname = \"t\"\n\n[dependencies]\nautumn-harvest = \"0.10\"\nautumn-harvest-plugin = \"0.10\"\nautumn-web = \"0.10\"\nserde = \"1\"\n";

    #[test]
    fn the_bump_replaces_each_named_line() {
        let bump = "[dependencies]\nautumn-harvest = { version = \"0.11\", features = [\"db\"] }\nautumn-harvest-plugin = \"0.11\"\nautumn-web = \"0.11\"\n";
        let text = apply_bump(MANIFEST, bump).unwrap();
        assert_eq!(
            text,
            "[package]\nname = \"t\"\n\n[dependencies]\nautumn-harvest = { version = \"0.11\", features = [\"db\"] }\nautumn-harvest-plugin = \"0.11\"\nautumn-web = \"0.11\"\nserde = \"1\"\n"
        );
    }

    #[test]
    fn a_bump_of_an_absent_dependency_fails() {
        let err = apply_bump(MANIFEST, "jiff = \"1\"\n")
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "the guide bumps `jiff`, but the manifest names it 0 time(s)"
        );
    }

    #[test]
    fn the_bump_block_is_the_one_that_names_the_plugin() {
        let guide = "```toml\n[server]\nx = 1\n```\n\n```toml\n[dependencies]\nautumn-harvest-plugin = \"0.11\"\n```\n";
        assert_eq!(
            bump_block(guide).unwrap().as_deref(),
            Some("[dependencies]\nautumn-harvest-plugin = \"0.11\"\n")
        );
        assert_eq!(bump_block("no blocks").unwrap(), None);
    }

    #[test]
    fn the_guide_of_this_checkout_has_a_bump_block() {
        let repo = repo_root();
        let version = workspace_version(&repo).unwrap();
        let guide =
            std::fs::read_to_string(repo.join(format!("docs/upgrading/{version}.md"))).unwrap();
        let block = bump_block(&guide).unwrap().expect("bump block");
        let minor = version
            .rsplit_once('.')
            .map_or(version.as_str(), |(m, _)| m);
        assert!(
            block.contains(&format!("autumn-harvest-plugin = \"{minor}\"")),
            "{block}"
        );
    }

    #[test]
    fn the_registry_version_is_read_from_metadata() {
        let meta = r#"{"packages":[
            {"name":"autumn-harvest","version":"0.11.0","source":"registry+https://github.com/rust-lang/crates.io-index"},
            {"name":"serde","version":"1.0.0","source":"registry+https://github.com/rust-lang/crates.io-index"}
        ]}"#;
        assert_eq!(
            resolved_version(meta, "autumn-harvest").unwrap().as_deref(),
            Some("0.11.0")
        );
        assert_eq!(resolved_version(meta, "autumn-web").unwrap(), None);
        assert!(resolved_version("x", "autumn-harvest").is_err());
    }

    #[test]
    fn a_missing_tag_names_the_fetch_command() {
        let err = read_at_tag(&repo_root(), "v0.0.0-no-such-tag", CH1)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("git fetch origin tag v0.0.0-no-such-tag"),
            "{err}"
        );
    }
}
