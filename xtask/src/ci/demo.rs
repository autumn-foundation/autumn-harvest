//! `cargo xtask ci demo`: run an example offline as its README shows, and
//! check the lines that prove it worked.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use smop::prelude::*;

use crate::util::repo_root;

/// Each demo of `cargo xtask ci demo`.
#[derive(Debug, Clone, Copy, Subcommand)]
pub enum Demo {
    /// Run the autoresearch lab: init, eight experiments, status, verify.
    Autoresearch,
    /// Run the agent-mesh help desk demo (issue #2276).
    AgentMesh,
    /// Run the agent-strategies example (issue #2450).
    AgentStrategies,
}

/// Runs one demo.
pub fn run(demo: Demo) -> Result<ExitCode> {
    let work = work_dir()?;
    match demo {
        Demo::Autoresearch => autoresearch(&work)?,
        Demo::AgentMesh => agent_mesh(&work)?,
        Demo::AgentStrategies => agent_strategies()?,
    }
    Ok(ExitCode::SUCCESS)
}

/// `RUNNER_TEMP` in Actions, else a directory under `target`.
fn work_dir() -> Result<PathBuf> {
    let dir = env::var_opt::<PathBuf>("RUNNER_TEMP")?
        .unwrap_or_else(|| repo_root().join("target").join("ci-demo"));
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

/// Runs `cargo run -p <package> -- <args>` and returns its stdout. The
/// output also goes to the log.
fn cargo_run(package: &str, args: &[&str]) -> Result<String> {
    let out = sh::cargo()
        .args(["run", "-p", package, "--"])
        .args(args)
        .dir(repo_root())
        .echo()
        .output()?;
    println!("{out}");
    Ok(out)
}

/// Fails unless `output` holds each of `needles`.
pub fn expect_lines(output: &str, needles: &[&str]) -> Result<()> {
    let missing: Vec<&&str> = needles.iter().filter(|n| !output.contains(**n)).collect();
    ensure!(missing.is_empty(), "the output lacks {missing:?}");
    Ok(())
}

/// Counts the lines of a file.
fn line_count(path: &Path) -> Result<usize> {
    Ok(std::fs::read_to_string(path)
        .with_context(|| format!("reading {}", path.display()))?
        .lines()
        .count())
}

fn autoresearch(work: &Path) -> Result<()> {
    let lab = work.join("ar-lab");
    let lab_arg = lab.to_string_lossy();
    if lab.exists() {
        std::fs::remove_dir_all(&lab)?;
    }
    cargo_run("autoresearch", &["init", &lab_arg])?;
    let run = cargo_run(
        "autoresearch",
        &[
            "run",
            "--lab",
            &lab_arg,
            "--tag",
            "demo",
            "--experiments",
            "8",
            "--explore",
            "100",
        ],
    )?;
    expect_lines(&run, &["(6 kept, 2 discarded, 1 crashed)"])?;
    cargo_run("autoresearch", &["status", "--lab", &lab_arg])?;
    cargo_run("autoresearch", &["verify", "--lab", &lab_arg])?;
    let rows = line_count(&lab.join("results.tsv"))?;
    ensure!(rows == 10, "results.tsv has {rows} lines, want 10");
    Ok(())
}

fn agent_mesh(work: &Path) -> Result<()> {
    let desk = work.join("desk");
    if desk.exists() {
        std::fs::remove_dir_all(&desk)?;
    }
    let out = cargo_run("agent-mesh", &["--dir", &desk.to_string_lossy(), "demo"])?;
    expect_lines(&out, &["2 open tickets", "I filed the reply to T-1"])?;
    let filed = line_count(&desk.join("filed.log"))?;
    ensure!(filed == 1, "filed.log has {filed} lines, want 1");
    Ok(())
}

fn agent_strategies() -> Result<()> {
    let out = cargo_run("agent-strategies", &[])?;
    expect_lines(
        &out,
        &[
            "single draw: answer",
            "best-of-3: answer",
            "vote: answer",
            "cascade: answer",
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expect_lines_names_what_is_missing() {
        assert!(expect_lines("a\nb\n", &["a", "b"]).is_ok());
        let err = expect_lines("a\n", &["a", "zz"]).unwrap_err();
        assert!(format!("{err}").contains("zz"));
    }
}
