//! Small CI gates with logic that once lived inline in `ci.yml`.
//!
//! - `cargo xtask ci comment-hygiene` picks the base of the Tier B ratchet.
//! - `cargo xtask ci schema-gate` is the issue #794 workflow schema gate.
//! - `cargo xtask ci jobs-passed` is the verdict of an aggregate job.
//! - `cargo xtask ci expect-tests` runs a test command and fails when its
//!   filter matched no test.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use smop::prelude::*;

use crate::util::repo_root;

/// Arguments of `cargo xtask ci expect-tests`.
#[derive(Debug, Args)]
pub struct ExpectTestsArgs {
    /// The cargo arguments of the test run, after `--`. The leading `cargo`
    /// is optional.
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

/// The all-zero SHA that GitHub sends as `before` on a new branch.
const ZERO_SHA: &str = "0000000000000000000000000000000000000000";

/// Runs `cargo xtask` again, with `args`, from the repository root.
fn xtask(args: &[&str]) -> Result<()> {
    sh::cmd(std::env::current_exe()?)
        .args(args)
        .dir(repo_root())
        .echo()
        .run()
}

fn git(args: &[&str]) -> sh::CommandBuilder {
    sh::cmd("git").args(args).dir(repo_root())
}

/// The base of the comment hygiene ratchet.
#[derive(Debug, PartialEq, Eq)]
pub enum HygieneBase {
    /// A pull request: the merge base with its target branch.
    Branch(String),
    /// A push: the commit before the whole push, not just its last commit.
    /// `HEAD~1` would let a violation of an earlier commit of the push
    /// through, in a file that the last commit did not touch.
    Before(String),
    /// The first push of a branch has nothing to compare. Tier A still
    /// gates. Tier B reports.
    None,
}

/// Picks the base from `github.base_ref` and `github.event.before`.
pub fn hygiene_base(base_ref: &str, before: &str) -> HygieneBase {
    if !base_ref.is_empty() {
        HygieneBase::Branch(base_ref.to_owned())
    } else if !before.is_empty() && before != ZERO_SHA {
        HygieneBase::Before(before.to_owned())
    } else {
        HygieneBase::None
    }
}

/// The arguments of the ratchet run of `audit` against `base`. A branch
/// base is fetched first, so the run compares against `FETCH_HEAD`.
pub fn ratchet_args<'a>(audit: &'a str, base: &'a HygieneBase) -> Vec<&'a str> {
    let mut args = vec!["audit", audit];
    match base {
        HygieneBase::Branch(_) => args.extend(["--base", "FETCH_HEAD"]),
        HygieneBase::Before(sha) => args.extend(["--base", sha.as_str()]),
        HygieneBase::None => {}
    }
    args
}

/// Runs the self-test of `audit`, then the audit against the base that
/// `BASE_REF` and `BEFORE` give.
fn ratchet(audit: &str) -> Result<ExitCode> {
    xtask(&["audit", audit, "--self-test"])?;
    let base_ref: String = env::var_or("BASE_REF", String::new())?;
    let before: String = env::var_or("BEFORE", String::new())?;
    let base = hygiene_base(&base_ref, &before);
    if let HygieneBase::Branch(branch) = &base {
        git(&["fetch", "--no-tags", "origin", branch])
            .echo()
            .run()?;
    }
    xtask(&ratchet_args(audit, &base))?;
    Ok(ExitCode::SUCCESS)
}

/// Runs the comment hygiene self-test, then the gate against the base that
/// `BASE_REF` and `BEFORE` give.
pub fn comment_hygiene() -> Result<ExitCode> {
    ratchet("comment-hygiene")
}

/// Runs the parity gaps self-test, then the gate against the base that
/// `BASE_REF` and `BEFORE` give. Each SQLite gap list only shrinks.
pub fn parity_gaps() -> Result<ExitCode> {
    ratchet("parity-gaps")
}

/// The checked-in workflow schema contract.
pub const SCHEMA_ARTIFACT: &str = "docs/workflow-schema-contract.json";

/// Runs `harvest schema check` with `args`.
fn schema_check(args: &[&str]) -> Result<()> {
    sh::cargo()
        .args([
            "run",
            "--quiet",
            "-p",
            "autumn-harvest-cli",
            "--bin",
            "harvest",
            "--",
            "schema",
            "check",
        ])
        .args(args)
        .dir(repo_root())
        .echo()
        .run()
}

/// The issue #794 gate on workflow payload schema changes.
///
/// 1. The checked-in artifact must be current, and each delta safe.
///    `--require-current` also refuses an unabsorbed compatible delta. A
///    baseline that may lag records an older deployment, but the gate reads
///    it as the last one. A field added in one release and removed in the
///    next would then be invisible, though replay of the data written in
///    between fails.
/// 2. The change of the artifact itself since `BASE_SHA` must be
///    acknowledged. Step 1 alone has a bypass: regenerate the artifact by
///    hand in the same PR, and the diff is empty. The previous revision of
///    the artifact is the only signal left.
pub fn schema_gate() -> Result<ExitCode> {
    let work = schema_work_dir()?;
    let current = emit_schema_contract(&work)?;
    let current_arg = current.to_string_lossy().into_owned();
    schema_check(&["--require-current", "--current", &current_arg])?;

    let base: String = env::var("BASE_SHA")?;
    // The matrix checkout is shallow, so fetch just the base commit.
    let _ = git(&["fetch", "--no-tags", "--depth=1", "origin", &base])
        .quiet()
        .success();
    acknowledge_schema(&base, &current, &work)?;
    Ok(ExitCode::SUCCESS)
}

/// The work directory of the schema gate: `RUNNER_TEMP` in Actions.
pub fn schema_work_dir() -> Result<PathBuf> {
    let work = env::var_opt::<PathBuf>("RUNNER_TEMP")?
        .unwrap_or_else(|| repo_root().join("target").join("schema-gate"));
    std::fs::create_dir_all(&work)?;
    Ok(work)
}

/// Writes the current schema contract to `work` and returns its path.
pub fn emit_schema_contract(work: &Path) -> Result<PathBuf> {
    let current = work.join("schema-current.json");
    let contract = sh::cargo()
        .args([
            "run",
            "--quiet",
            "-p",
            "autumn-harvest",
            "--no-default-features",
            "--features",
            "schema",
            "--example",
            "schema_workflow",
            "--",
            "--emit-contract",
        ])
        .dir(repo_root())
        .echo()
        .output()?;
    std::fs::write(&current, contract)?;
    Ok(current)
}

/// Checks that each change of the artifact since `base` is acknowledged.
pub fn acknowledge_schema(base: &str, current: &Path, work: &Path) -> Result<()> {
    let has = |object: &str| {
        git(&["cat-file", "-e", object])
            .quiet()
            .success()
            .unwrap_or(false)
    };
    if !has(&format!("{base}^{{commit}}")) {
        // A force-push or a failed fetch. Step 1 still ran, and a reviewer
        // sees the artifact in the diff, so warn instead of blocking.
        println!(
            "::warning::base commit {base} unavailable; skipped the acknowledgement check, review artifact changes manually"
        );
    } else if has(&format!("{base}:{SCHEMA_ARTIFACT}")) {
        let previous = git(&["show", &format!("{base}:{SCHEMA_ARTIFACT}")])
            .quiet()
            .output()?;
        let baseline = work.join("schema-base.json");
        std::fs::write(&baseline, previous)?;
        schema_check(&[
            "--baseline",
            &baseline.to_string_lossy(),
            "--current",
            &current.to_string_lossy(),
            "--acknowledged-in",
            SCHEMA_ARTIFACT,
        ])?;
    } else {
        println!("no artifact at {base}; first introduction, nothing to compare");
    }
    Ok(())
}

/// Whether each result of `needs.*.result` is `success` or `skipped`.
pub fn all_passed(results: &str) -> Result<(), String> {
    results
        .split_whitespace()
        .find(|r| !matches!(*r, "success" | "skipped"))
        .map_or(Ok(()), |bad| Err(bad.to_owned()))
}

/// Fails when a job of `RESULTS` did not pass or skip.
pub fn jobs_passed() -> Result<ExitCode> {
    let results: String = env::var_or("RESULTS", String::new())?;
    println!("Results: {results}");
    if let Err(bad) = all_passed(&results) {
        println!("::error::A required job ended with '{bad}'.");
        return Ok(ExitCode::FAILURE);
    }
    Ok(ExitCode::SUCCESS)
}

/// Whether the output of `cargo test` reports one passed test or more.
///
/// `cargo test` exits 0 when a filter matches nothing, so a renamed harness
/// would pass silently without this check.
pub fn ran_tests(output: &str) -> bool {
    output.lines().any(|line| {
        line.strip_prefix("test result: ok. ")
            .and_then(|rest| rest.split_once(" passed"))
            .and_then(|(count, _)| count.parse::<u64>().ok())
            .is_some_and(|count| count > 0)
    })
}

/// Runs the test command and fails when it ran no test.
pub fn expect_tests(args: &ExpectTestsArgs) -> Result<ExitCode> {
    let command: Vec<&str> = args
        .command
        .iter()
        .map(String::as_str)
        .skip_while(|a| *a == "cargo")
        .collect();
    let captured = sh::cargo()
        .args(&command)
        .dir(repo_root())
        .echo()
        .stderr_to_stdout()
        .capture()?;
    print!("{}", captured.stdout());
    if !captured.success() {
        return Ok(ExitCode::FAILURE);
    }
    if !ran_tests(captured.stdout()) {
        println!("::error::`cargo {}` ran no test", command.join(" "));
        return Ok(ExitCode::FAILURE);
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pull_request_ratchets_against_its_target_branch() {
        assert_eq!(
            hygiene_base("trunk-dev", "abc"),
            HygieneBase::Branch("trunk-dev".to_owned())
        );
    }

    #[test]
    fn a_push_ratchets_against_the_commit_before_the_push() {
        assert_eq!(
            hygiene_base("", "abc123"),
            HygieneBase::Before("abc123".to_owned())
        );
    }

    #[test]
    fn the_ratchet_runs_against_the_fetched_branch_or_the_commit_before() {
        let branch = HygieneBase::Branch("trunk-dev".to_owned());
        assert_eq!(
            ratchet_args("parity-gaps", &branch),
            ["audit", "parity-gaps", "--base", "FETCH_HEAD"]
        );
        let before = HygieneBase::Before("abc123".to_owned());
        assert_eq!(
            ratchet_args("comment-hygiene", &before),
            ["audit", "comment-hygiene", "--base", "abc123"]
        );
        assert_eq!(
            ratchet_args("parity-gaps", &HygieneBase::None),
            ["audit", "parity-gaps"]
        );
    }

    #[test]
    fn a_first_push_has_no_base() {
        assert_eq!(hygiene_base("", ZERO_SHA), HygieneBase::None);
        assert_eq!(hygiene_base("", ""), HygieneBase::None);
    }

    #[test]
    fn only_success_and_skipped_pass() {
        assert!(all_passed("success skipped success").is_ok());
        assert!(all_passed("").is_ok());
        assert_eq!(all_passed("success failure"), Err("failure".to_owned()));
        assert_eq!(all_passed("cancelled"), Err("cancelled".to_owned()));
    }

    #[test]
    fn a_filter_that_matches_nothing_is_caught() {
        assert!(ran_tests(
            "running 3 tests\ntest result: ok. 3 passed; 0 failed"
        ));
        assert!(!ran_tests("test result: ok. 0 passed; 0 failed"));
        assert!(!ran_tests("nothing"));
        assert!(ran_tests(
            "test result: ok. 0 passed; 0 failed\ntest result: ok. 12 passed; 0 failed"
        ));
    }
}
