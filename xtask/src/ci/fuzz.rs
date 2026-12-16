//! `cargo xtask ci fuzz`: the steps of one target in `fuzz-nightly.yml`.
//!
//! Each step reads the target from `TARGET` and the nightly from
//! `FUZZ_TOOLCHAIN`. `fuzz/` is not a workspace member and builds on
//! nightly only, so each step runs `cargo +<nightly> fuzz` from `fuzz/`.
//!
//! The corpus lives in a run artifact, not in the actions cache. The CI
//! build caches fill the cache, and GitHub evicted a corpus entry within
//! minutes. `restore` downloads the newest artifact of the same name from a
//! run of this repository, so a fork cannot seed the nightly.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use smop::prelude::*;

use super::runner::append_github_output;
use crate::dev::fuzz_smoke::{DEFAULT_TOOLCHAIN, corpus_dirs};
use crate::util::repo_path;

/// The longest fuzz run of one target, in seconds. It stays well inside the
/// job timeout, so the corpus save still runs.
pub const MAX_SECONDS: u64 = 1800;

/// The prefix of the corpus artifact of a target.
pub const ARTIFACT_PREFIX: &str = "fuzz-corpus-";

/// Each step of `cargo xtask ci fuzz`.
#[derive(Debug, Clone, Copy, Subcommand)]
pub enum Step {
    /// Build the target with the pinned nightly and the workspace lockfile.
    Build,
    /// Download the newest corpus artifact of the target.
    ///
    /// A failed listing or download does not fail the step. It writes the
    /// step output `lost=true`, and the job then saves no corpus. Otherwise
    /// the next run would restore the small corpus and lose the grown one.
    Restore,
    /// Fuzz the target for `SECONDS_PER_TARGET`, at most [`MAX_SECONDS`],
    /// over its corpus and its seeds.
    Run,
    /// Minimize the corpus of the target.
    Cmin,
}

/// The name of the corpus artifact of `target`.
pub fn artifact_name(target: &str) -> String {
    format!("{ARTIFACT_PREFIX}{target}")
}

/// Picks the run whose corpus artifact to restore.
///
/// It takes only an unexpired artifact of a run of this repository, on this
/// branch or the default branch. An artifact of this branch comes first.
pub fn pick_run(
    artifacts: &serde_json::Value,
    repo_id: u64,
    own_branch: &str,
    default_branch: &str,
) -> Option<u64> {
    let candidates: Vec<(&str, u64)> = artifacts
        .get("artifacts")?
        .as_array()?
        .iter()
        .filter(|a| a.get("expired").and_then(serde_json::Value::as_bool) != Some(true))
        .filter_map(|a| {
            let run = a.get("workflow_run")?;
            let repo = run.get("head_repository_id")?.as_u64()?;
            let branch = run.get("head_branch")?.as_str()?;
            let id = run.get("id")?.as_u64()?;
            (repo == repo_id && (branch == own_branch || branch == default_branch))
                .then_some((branch, id))
        })
        .collect();
    candidates
        .iter()
        .find(|(branch, _)| *branch == own_branch)
        .or_else(|| candidates.first())
        .map(|(_, id)| *id)
}

/// The fuzz time of one target: the input, capped at [`MAX_SECONDS`].
pub fn fuzz_seconds(input: u64) -> u64 {
    input.min(MAX_SECONDS)
}

fn target() -> Result<String> {
    env::var("TARGET")
}

fn toolchain() -> Result<String> {
    env::var_or("FUZZ_TOOLCHAIN", DEFAULT_TOOLCHAIN.to_owned())
}

/// `cargo +<nightly>` in `fuzz/`.
///
/// `cargo xtask` sets `RUSTUP_TOOLCHAIN` to the workspace pin. It is removed
/// here, so no tool that cargo-fuzz starts falls back to that pin.
fn nightly_cargo(fuzz_dir: &Path) -> Result<sh::CommandBuilder> {
    Ok(sh::cmd("cargo")
        .arg(format!("+{}", toolchain()?))
        .env_remove("RUSTUP_TOOLCHAIN")
        .dir(fuzz_dir)
        .echo())
}

/// The number of files under `dir`.
fn corpus_size(dir: &Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |entries| {
        entries
            .flatten()
            .map(|entry| {
                let path = entry.path();
                if path.is_dir() { corpus_size(&path) } else { 1 }
            })
            .sum()
    })
}

/// Runs one step of `cargo xtask ci fuzz`.
pub fn run(step: Step) -> Result<ExitCode> {
    let fuzz_dir = repo_path("fuzz");
    let target = target()?;
    let corpus = fuzz_dir.join("corpus").join(&target);
    match step {
        Step::Build => {
            std::fs::copy(repo_path("Cargo.lock"), fuzz_dir.join("Cargo.lock"))
                .context("copying Cargo.lock into fuzz/")?;
            nightly_cargo(&fuzz_dir)?
                .args(["fuzz", "build", &target])
                .run()?;
        }
        Step::Restore => restore(&target, &corpus)?,
        Step::Run => {
            std::fs::create_dir_all(&corpus)?;
            println!("corpus size before: {}", corpus_size(&corpus));
            let seconds = fuzz_seconds(env::var("SECONDS_PER_TARGET")?);
            let dirs: Vec<PathBuf> = corpus_dirs(&fuzz_dir, &target);
            nightly_cargo(&fuzz_dir)?
                .args(["fuzz", "run", &target])
                .args(&dirs)
                .arg("--")
                .arg(format!("-max_total_time={seconds}"))
                .arg("-timeout=30")
                .run()?;
        }
        Step::Cmin => {
            nightly_cargo(&fuzz_dir)?
                .args(["fuzz", "cmin", &target])
                .arg(format!("corpus/{target}"))
                .run()?;
            println!("corpus size after: {}", corpus_size(&corpus));
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Marks the corpus as lost: an empty corpus, and the step output
/// `lost=true`, so the job saves nothing.
fn lost(corpus: &Path, why: &str) -> Result<()> {
    println!("::warning::{why}; the fuzzer starts from the seeds, and this run saves no corpus");
    if corpus.exists() {
        std::fs::remove_dir_all(corpus)?;
    }
    std::fs::create_dir_all(corpus)?;
    append_github_output("lost", "true")
}

fn restore(target: &str, corpus: &Path) -> Result<()> {
    std::fs::create_dir_all(corpus)?;
    let repo: String = env::var("GITHUB_REPOSITORY")?;
    let repo_id: u64 = env::var("REPO_ID")?;
    let own_branch: String = env::var_or("OWN_BRANCH", String::new())?;
    let default_branch: String = env::var_or("DEFAULT_BRANCH", String::new())?;
    let name = artifact_name(target);
    let listing = sh::cmd("gh")
        .arg("api")
        .arg(format!(
            "repos/{repo}/actions/artifacts?name={name}&per_page=100"
        ))
        .quiet()
        .capture();
    let artifacts = match listing {
        Ok(out) if out.success() => serde_json::from_str(out.stdout()).ok(),
        _ => None,
    };
    let Some(artifacts) = artifacts else {
        return lost(corpus, "could not list the corpus artifacts");
    };
    let Some(run_id) = pick_run(&artifacts, repo_id, &own_branch, &default_branch) else {
        println!("no corpus artifact; the fuzzer starts from the seeds");
        return Ok(());
    };
    let downloaded = sh::cmd("gh")
        .args(["run", "download", &run_id.to_string(), "--repo", &repo])
        .args(["--name", &name, "--dir"])
        .arg(corpus)
        .echo()
        .success()
        .unwrap_or(false);
    if !downloaded {
        return lost(
            corpus,
            &format!("could not download the corpus of run {run_id}"),
        );
    }
    println!("restored the corpus of run {run_id}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn artifact(repo: u64, branch: &str, id: u64, expired: bool) -> serde_json::Value {
        serde_json::json!({
            "expired": expired,
            "workflow_run": { "id": id, "head_repository_id": repo, "head_branch": branch }
        })
    }

    fn listing(items: &[serde_json::Value]) -> serde_json::Value {
        serde_json::json!({ "artifacts": items })
    }

    #[test]
    fn the_own_branch_comes_before_the_default_branch() {
        let list = listing(&[
            artifact(1, "trunk-dev", 10, false),
            artifact(1, "feature", 11, false),
        ]);
        assert_eq!(pick_run(&list, 1, "feature", "trunk-dev"), Some(11));
        assert_eq!(pick_run(&list, 1, "other", "trunk-dev"), Some(10));
    }

    #[test]
    fn a_fork_run_never_seeds_the_corpus() {
        let list = listing(&[artifact(2, "feature", 11, false)]);
        assert_eq!(pick_run(&list, 1, "feature", "trunk-dev"), None);
    }

    #[test]
    fn an_expired_or_foreign_branch_artifact_is_skipped() {
        let list = listing(&[
            artifact(1, "feature", 11, true),
            artifact(1, "elsewhere", 12, false),
        ]);
        assert_eq!(pick_run(&list, 1, "feature", "trunk-dev"), None);
        assert_eq!(pick_run(&serde_json::json!({}), 1, "f", "t"), None);
    }

    #[test]
    fn the_fuzz_time_is_capped() {
        assert_eq!(fuzz_seconds(60), 60);
        assert_eq!(fuzz_seconds(99_999), MAX_SECONDS);
    }

    #[test]
    fn the_artifact_name_matches_the_upload_step() {
        assert_eq!(artifact_name("fuzz_replay"), "fuzz-corpus-fuzz_replay");
    }
}
