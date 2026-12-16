//! `cargo xtask ci release-pr`: the checks of `release-pr.yml`.
//!
//! The release PR goes from trunk-dev into trunk. The push run on trunk-dev
//! already ran the full matrix on its head. These steps check what that run
//! cannot: the merge itself, and the ratchets over the whole release.

use std::process::ExitCode;

use smop::prelude::*;

use super::gates::{acknowledge_schema, emit_schema_contract, schema_work_dir};
use crate::util::repo_root;

/// The path that names the commit that added the comment hygiene gate. The
/// gate first landed as this script. The file is gone, but `git log` finds
/// it.
pub const HYGIENE_GATE_ORIGIN: &str = "docs/audits/comment-hygiene.py";

/// Each step of `cargo xtask ci release-pr`.
#[derive(Debug, Clone, Copy, Subcommand)]
pub enum Step {
    /// Fail when the merge into trunk differs from the trunk-dev head
    /// `HEAD_SHA`.
    ///
    /// Then trunk holds a change that trunk-dev lacks, for example a hotfix,
    /// and no run tested the merge.
    MergeEqualsHead,
    /// Ratchet comment hygiene over the whole release against `BASE_REF`.
    CommentHygiene,
    /// Check each change of the schema contract since `BASE_SHA` against
    /// its acknowledgement (issue #794).
    SchemaAcknowledgement,
}

/// Runs one step of `cargo xtask ci release-pr`.
pub fn run(step: Step) -> Result<ExitCode> {
    match step {
        Step::MergeEqualsHead => merge_equals_head(),
        Step::CommentHygiene => comment_hygiene(),
        Step::SchemaAcknowledgement => schema_acknowledgement(),
    }
}

/// Runs `git` in the repository root.
fn git(args: &[&str]) -> sh::CommandBuilder {
    sh::cmd("git").args(args).dir(repo_root())
}

/// The tree of `commit`.
fn tree(commit: &str) -> Result<String> {
    Ok(git(&["rev-parse", &format!("{commit}^{{tree}}")])
        .quiet()
        .output()?
        .trim()
        .to_owned())
}

/// The default ref of a `pull_request` run is the merge commit, so `HEAD`
/// is the merge into trunk.
fn merge_equals_head() -> Result<ExitCode> {
    let head_sha: String = env::var("HEAD_SHA")?;
    let merged = tree("HEAD")?;
    let head = tree(&head_sha)?;
    if merged != head {
        println!(
            "::error::The merge into trunk differs from the trunk-dev head. \
             The push run on trunk-dev did not test it. Merge trunk into trunk-dev, then push."
        );
        let _ = git(&["diff", "--stat", &head_sha, "HEAD"]).run();
        return Ok(ExitCode::FAILURE);
    }
    println!("The merge into trunk equals the trunk-dev head (tree {head}).");
    Ok(ExitCode::SUCCESS)
}

/// The base of the release ratchet.
///
/// The ratchet counts against the merge base. While trunk is older than the
/// gate, the merge base is the last release, and the count would include the
/// debt from before the gate. Then the ratchet counts against the commit
/// that added the gate.
pub const fn ratchet_base(gate: Option<&str>, gate_is_ancestor_of_merge_base: bool) -> &str {
    match gate {
        Some(gate) if !gate_is_ancestor_of_merge_base => gate,
        _ => "FETCH_HEAD",
    }
}

fn comment_hygiene() -> Result<ExitCode> {
    let base_ref: String = env::var("BASE_REF")?;
    let xtask = std::env::current_exe()?;
    sh::cmd(&xtask)
        .args(["audit", "comment-hygiene", "--self-test"])
        .dir(repo_root())
        .run()?;
    git(&["fetch", "--no-tags", "origin", &base_ref])
        .echo()
        .run()?;
    let gate = git(&[
        "log",
        "--diff-filter=A",
        "--format=%H",
        "-1",
        "--",
        HYGIENE_GATE_ORIGIN,
    ])
    .quiet()
    .output()?;
    let gate = Some(gate.trim()).filter(|g| !g.is_empty());
    let merge_base = git(&["merge-base", "FETCH_HEAD", "HEAD"])
        .quiet()
        .output()
        .map(|mb| mb.trim().to_owned())
        .unwrap_or_default();
    // Without a gate commit or a merge base, the merge base rule holds.
    let gate_is_ancestor = match gate {
        Some(gate) if !merge_base.is_empty() => {
            git(&["merge-base", "--is-ancestor", gate, &merge_base])
                .quiet()
                .success()?
        }
        _ => true,
    };
    let base = ratchet_base(gate, gate_is_ancestor);
    sh::cmd(&xtask)
        .args(["audit", "comment-hygiene", "--base", base])
        .dir(repo_root())
        .echo()
        .run()?;
    Ok(ExitCode::SUCCESS)
}

/// Step 2 of the issue #794 gate in ci.yml, with the release base. The push
/// run already checked that the artifact is current, so this step checks
/// only that each change since trunk is acknowledged.
fn schema_acknowledgement() -> Result<ExitCode> {
    let base: String = env::var("BASE_SHA")?;
    let work = schema_work_dir()?;
    let current = emit_schema_contract(&work)?;
    git(&["fetch", "--no-tags", "--depth=1", "origin", &base])
        .echo()
        .run()?;
    acknowledge_schema(&base, &current, &work)?;
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ratchet_uses_the_merge_base_once_it_holds_the_gate() {
        assert_eq!(ratchet_base(Some("abc"), true), "FETCH_HEAD");
        assert_eq!(ratchet_base(None, false), "FETCH_HEAD");
    }

    #[test]
    fn an_older_merge_base_falls_back_to_the_gate_commit() {
        assert_eq!(ratchet_base(Some("abc"), false), "abc");
    }
}
