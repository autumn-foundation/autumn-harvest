//! `cargo xtask ci changes`: decide whether a push or a pull request is
//! docs-only.
//!
//! The `changes` job of `ci.yml` runs it. It writes three step outputs to
//! `GITHUB_OUTPUT`:
//!
//! - `base_sha`: the base of this push or pull request. The issue #794
//!   schema gate compares against it.
//! - `code`: `true` when any changed path is not docs. The test matrix runs
//!   only then. It is always `true` for a tag, which is a release.
//! - `chapter`: `true` when the standalone chapter, its reference or its
//!   crate changed. Issue #1614 runs the `standalone-chapter` job then, also
//!   on a docs-only change.
//!
//! It reads `PR_BASE`, `PR_HEAD` and `PUSH_BEFORE` from the step, and
//! `GITHUB_EVENT_NAME`, `GITHUB_SHA` and `GITHUB_REF` from Actions.

use std::process::ExitCode;

use smop::prelude::*;

use super::runner::append_github_output;

/// Arguments of `cargo xtask ci changes`. It has none.
#[derive(Debug, Args)]
pub struct Args {}

/// The paths of a docs-only change: everything under `docs/`, and every
/// markdown file.
const DOCS_ONLY: &str = r"^(docs/|.*\.md$)";

/// Docs paths that are code anyway.
///
/// `docs/workflow-schema-contract.json` is a checked-in contract, not prose.
/// The issue #794 gate compares it against the generated contract, so a
/// baseline-only change must still run the matrix. The API contract and the
/// `OpenAPI` document generated from it are the same kind of file. The
/// autoresearch example compiles its `program.md` and its lab markdown into
/// the binary, and its tests read them.
const CODE_ANYWAY: &[&str] = &[
    r"^docs/(workflow-schema-contract|api-contract|openapi)\.json$",
    r"^examples/autoresearch/(program\.md|lab/)",
];

/// The paths that run the `standalone-chapter` job (issue #1614).
const CHAPTER: &str = r"^(docs/embedding\.md|docs/getting-started/(standalone-axum|02-first-workflow)\.md|examples/standalone-quickstart/|xtask/src/dev/run_standalone_chapter\.rs)";

/// What the changed paths ask CI to run.
#[derive(Debug, PartialEq, Eq)]
pub struct Verdict {
    /// Some path is code, so the test matrix runs.
    pub code: bool,
    /// The standalone chapter changed.
    pub chapter: bool,
}

/// Classifies the output of `git diff --name-only`.
///
/// An empty diff counts as code. The old shell gate fed one empty line to
/// `grep -v`, which matched it, and a run with nothing to compare must not
/// skip the tests.
pub fn classify(changed: &str) -> Result<Verdict> {
    let docs = regex::Regex::new(DOCS_ONLY)?;
    let anyway = CODE_ANYWAY
        .iter()
        .map(|p| regex::Regex::new(p))
        .collect::<Result<Vec<_>, _>>()?;
    let chapter = regex::Regex::new(CHAPTER)?;
    let paths: Vec<&str> = changed.lines().collect();
    let code = paths.is_empty()
        || paths
            .iter()
            .any(|p| !docs.is_match(p) || anyway.iter().any(|re| re.is_match(p)));
    Ok(Verdict {
        code,
        chapter: paths.iter().any(|p| chapter.is_match(p)),
    })
}

/// Whether `gref` is a tag, so the run is the gate of a release.
fn is_tag(gref: &str) -> bool {
    gref.starts_with("refs/tags/")
}

fn git(args: &[&str]) -> sh::CommandBuilder {
    sh::cmd("git").args(args).dir(crate::util::repo_root())
}

fn commit_exists(rev: &str) -> bool {
    !rev.is_empty()
        && git(&["cat-file", "-e", &format!("{rev}^{{commit}}")])
            .quiet()
            .success()
            .unwrap_or(false)
}

/// Runs `cargo xtask ci changes`.
pub fn run(_args: &Args) -> Result<ExitCode> {
    let event: String = env::var_or("GITHUB_EVENT_NAME", String::new())?;
    let (mut base, head) = if event == "pull_request" {
        (
            env::var_or("PR_BASE", String::new())?,
            env::var_or("PR_HEAD", String::new())?,
        )
    } else {
        (
            env::var_or("PUSH_BEFORE", String::new())?,
            env::var::<String>("GITHUB_SHA")?,
        )
    };
    // A new branch has no usable base, so fall back to the previous commit.
    if !commit_exists(&base) {
        git(&["rev-parse", "HEAD~1"])
            .quiet()
            .output()
            .or_else(|_| git(&["rev-parse", "HEAD"]).quiet().output())?
            .trim()
            .clone_into(&mut base);
    }
    println!("Comparing {base}...{head}");
    append_github_output("base_sha", &base)?;

    // A push to trunk-dev decides docs-only against trunk, the last release.
    // A newer push cancels the run of an older one. A diff against a
    // docs-only newer push would skip the tests, and the code of the older
    // push would never run. The release PR gets no ci.yml run, so this push
    // run is its backstop. `base_sha` above stays per push.
    let mut diff_base = base.clone();
    let gref: String = env::var_or("GITHUB_REF", String::new())?;
    if event == "push" && gref == "refs/heads/trunk-dev" {
        if git(&["fetch", "--no-tags", "origin", "trunk"]).success()? {
            git(&["rev-parse", "FETCH_HEAD"])
                .quiet()
                .output()?
                .trim()
                .clone_into(&mut diff_base);
            println!("trunk-dev push: deciding docs-only against trunk ({diff_base})");
        } else {
            println!("::warning::could not fetch trunk; deciding docs-only against {base}");
        }
    }

    // `--no-renames` makes a code-to-docs move show the deleted source path.
    let changed = git(&["diff", "--name-only", "--no-renames", &diff_base, &head])
        .quiet()
        .output()?;
    println!("Changed files:\n{}", changed.trim_end());
    let mut verdict = classify(&changed)?;
    // A release runs every suite, also when only docs changed since the last
    // commit (issue #3185).
    verdict.code |= is_tag(&gref);
    append_github_output("code", &verdict.code.to_string())?;
    append_github_output("chapter", &verdict.chapter.to_string())?;
    println!("code={} chapter={}", verdict.code, verdict.chapter);
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verdict(changed: &str) -> Verdict {
        classify(changed).unwrap()
    }

    #[test]
    fn docs_and_markdown_alone_are_docs_only() {
        let v = verdict("docs/guide.md\nREADME.md\ncrates/x/CHANGELOG.md\ndocs/img/a.png\n");
        assert!(!v.code);
        assert!(!v.chapter);
    }

    #[test]
    fn any_source_path_is_code() {
        assert!(verdict("docs/a.md\ncrates/autumn-harvest/src/lib.rs\n").code);
    }

    #[test]
    fn the_contract_artifacts_are_code() {
        for path in [
            "docs/workflow-schema-contract.json",
            "docs/api-contract.json",
            "docs/openapi.json",
            "examples/autoresearch/program.md",
            "examples/autoresearch/lab/README.md",
        ] {
            assert!(verdict(path).code, "{path}");
        }
        assert!(!verdict("docs/other.json").code);
    }

    #[test]
    fn a_tag_is_a_release_and_a_branch_is_not() {
        assert!(is_tag("refs/tags/v0.12.1"));
        assert!(!is_tag("refs/heads/trunk-dev"));
        assert!(!is_tag(""));
    }

    #[test]
    fn an_empty_diff_runs_the_tests() {
        assert!(verdict("").code);
    }

    #[test]
    fn the_chapter_paths_run_the_chapter_job() {
        for path in [
            "docs/embedding.md",
            "docs/getting-started/standalone-axum.md",
            "docs/getting-started/02-first-workflow.md",
            "examples/standalone-quickstart/src/main.rs",
            "xtask/src/dev/run_standalone_chapter.rs",
        ] {
            assert!(verdict(path).chapter, "{path}");
        }
        assert!(!verdict("docs/getting-started/01-install.md").chapter);
    }
}
