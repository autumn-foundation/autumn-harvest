//! CI wiring guard for the release PR from `trunk-dev` into `trunk`.
//!
//! `ci.yml` runs on each push to `trunk-dev`. It ran on the release PR too,
//! so each push to `trunk-dev` ran the full matrix twice on one tree. Now
//! `ci.yml` runs on pull requests into `trunk-dev` only. The check runs of the
//! push run sit on the head commit of the release PR, so they report there.
//!
//! `release-pr.yml` keeps what the second run gave. It fails when the merge
//! result differs from the head, because the push run did not test that
//! merge. It also runs the two gates that diff against the PR base. They
//! cover the whole release there. A push run diffs against one push only, and
//! a newer push can cancel it.
//!
//! It also packages each publishable crate, with no registry token. The
//! maintainer publishes by hand after the tag, so a packaging defect must
//! show on the release PR first.

use serde_yaml::Value;

use super::ci_run_coverage::{parse_workflow, repo_root, workflow_run_commands};

const CI: &str = ".github/workflows/ci.yml";
const RELEASE_PR: &str = ".github/workflows/release-pr.yml";

/// The branches of one trigger of a workflow.
fn branches<'a>(doc: &'a Value, event: &str) -> Vec<&'a str> {
    doc.get("on")
        .and_then(|on| on.get(event))
        .and_then(|e| e.get("branches"))
        .and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect()
}

/// The run commands of one job, joined.
fn job_runs(doc: &Value, job: &str) -> String {
    let job = doc
        .get("jobs")
        .and_then(|jobs| jobs.get(job))
        .unwrap_or_else(|| panic!("{RELEASE_PR} must have a `{job}` job"));
    job.get("steps")
        .and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(|step| step.get("run").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn ci_runs_on_pushes_to_trunk_dev_but_not_on_the_release_pr() {
    let ci = parse_workflow(CI);
    assert!(
        branches(&ci, "push").contains(&"trunk-dev"),
        "the push run on trunk-dev is the full run that the release PR relies on"
    );
    let pr = branches(&ci, "pull_request");
    assert_eq!(
        pr,
        ["trunk-dev"],
        "ci.yml must run on pull requests into trunk-dev only. A run on the \
         release PR repeats the push run on the same tree."
    );
}

#[test]
fn release_pr_workflow_runs_on_pull_requests_into_trunk() {
    let doc = parse_workflow(RELEASE_PR);
    assert_eq!(branches(&doc, "pull_request"), ["trunk"]);
    let types: Vec<&str> = doc["on"]["pull_request"]["types"]
        .as_sequence()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        types.contains(&"ready_for_review"),
        "a draft that becomes ready must run: {types:?}"
    );
    assert_eq!(
        doc["permissions"]["contents"].as_str(),
        Some("read"),
        "the token must be read-only"
    );
}

#[test]
fn release_pr_fails_when_the_merge_differs_from_the_head() {
    let doc = parse_workflow(RELEASE_PR);
    let runs = job_runs(&doc, "merge-equals-head");
    for needle in ["HEAD^{tree}", "^{tree}", "exit 1"] {
        assert!(
            runs.contains(needle),
            "the tree check must use `{needle}`:\n{runs}"
        );
    }
}

#[test]
fn release_pr_ratchets_comment_hygiene_over_the_whole_release() {
    let doc = parse_workflow(RELEASE_PR);
    let runs = job_runs(&doc, "comment-hygiene");
    for needle in [
        "cargo xtask audit comment-hygiene --self-test",
        "cargo xtask audit comment-hygiene --base \"$BASE\"",
        "git merge-base --is-ancestor",
        // The commit that added the gate. The gate first landed at this
        // path, and `git log` still finds that commit after the port.
        "--diff-filter=A --format=%H -1 -- docs/audits/comment-hygiene.py",
    ] {
        assert!(
            runs.contains(needle),
            "the release ratchet must run `{needle}`:\n{runs}"
        );
    }
}

#[test]
fn release_pr_checks_schema_acknowledgements_since_trunk() {
    let doc = parse_workflow(RELEASE_PR);
    let runs = job_runs(&doc, "schema-acknowledgement");
    for needle in [
        "--emit-contract",
        "schema check --baseline",
        "--acknowledged-in",
        "pull_request.base.sha",
    ] {
        let found = runs.contains(needle)
            || serde_yaml::to_string(&doc["jobs"]["schema-acknowledgement"])
                .is_ok_and(|job| job.contains(needle));
        assert!(
            found,
            "the release schema gate must use `{needle}`:\n{runs}"
        );
    }
}

/// The release workflow never builds the full matrix.
#[test]
fn release_pr_workflow_runs_no_test_suite() {
    let doc = parse_workflow(RELEASE_PR);
    for run in workflow_run_commands(&doc) {
        assert!(
            !run.contains("cargo test"),
            "the push run on trunk-dev runs the tests: {run}"
        );
    }
}

/// A push to `trunk-dev` decides docs-only against `trunk`, not the last push.
///
/// A newer push cancels the run of an older one. If the newer push changes
/// docs only, a diff against it skips the tests, and the code of the older
/// push is never tested. The release PR run once caught that, because it
/// diffed against `trunk`. The push run does the same now.
#[test]
fn a_trunk_dev_push_decides_docs_only_against_trunk() {
    let ci = parse_workflow(CI);
    let runs = ci["jobs"]["changes"]["steps"]
        .as_sequence()
        .into_iter()
        .flatten()
        .filter_map(|step| step.get("run").and_then(Value::as_str))
        .collect::<Vec<_>>();
    assert!(
        runs.iter()
            .any(|run| run.trim() == "cargo xtask ci changes"),
        "the changes job must run `cargo xtask ci changes`:\n{runs:?}"
    );
    let filter = std::fs::read_to_string(repo_root().join("xtask/src/ci/changes.rs"))
        .expect("xtask/src/ci/changes.rs is readable");
    for needle in [
        "gref == \"refs/heads/trunk-dev\"",
        "git(&[\"fetch\", \"--no-tags\", \"origin\", \"trunk\"])",
        "git(&[\"diff\", \"--name-only\", \"--no-renames\", &diff_base, &head])",
    ] {
        assert!(
            filter.contains(needle),
            "`cargo xtask ci changes` must use `{needle}`"
        );
    }
}

/// A release PR packages each publishable crate before the tag.
#[test]
fn release_pr_packages_every_publishable_crate() {
    let doc = parse_workflow(RELEASE_PR);
    let runs = job_runs(&doc, "crate-packaging");
    assert!(
        runs.contains("cargo xtask check crate-packaging"),
        "the release PR must run the packaging check:\n{runs}"
    );
    for flag in ["--plan-only", "--no-verify", "--allow-dirty"] {
        assert!(
            !runs.contains(flag),
            "the release PR runs the full check, with no `{flag}`:\n{runs}"
        );
    }
    assert_eq!(
        doc["jobs"]["crate-packaging"]["if"].as_str(),
        Some("github.event.pull_request.draft == false"),
        "a draft release PR skips the slow packaging build"
    );
}

/// Publishing stays manual. No workflow holds a registry token or publishes.
#[test]
fn no_workflow_holds_a_registry_token_or_publishes() {
    let release_pr = parse_workflow(RELEASE_PR);
    let job = &release_pr["jobs"]["crate-packaging"];
    assert!(
        job.is_mapping(),
        "{RELEASE_PR} must have a `crate-packaging` job"
    );
    let text = serde_yaml::to_string(job).expect("job");
    assert!(
        !text.contains("secrets."),
        "the packaging job must read no secret:\n{text}"
    );
    assert_eq!(
        release_pr["permissions"]["contents"].as_str(),
        Some("read"),
        "the release PR token must be read-only"
    );
    assert!(
        job["permissions"].is_null() || job["permissions"]["contents"].as_str() == Some("read"),
        "the packaging job must keep the read-only token: {:?}",
        job["permissions"]
    );

    let dir = super::ci_run_coverage::repo_root().join(".github/workflows");
    let mut checked = 0;
    for entry in std::fs::read_dir(&dir).expect("workflows") {
        let path = entry.expect("entry").path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("yml") {
            continue;
        }
        checked += 1;
        let rel = format!(
            ".github/workflows/{}",
            path.file_name().unwrap_or_default().to_string_lossy()
        );
        let text = std::fs::read_to_string(&path).expect("workflow");
        for needle in [
            "CARGO_REGISTRY_TOKEN",
            "NPM_TOKEN",
            "NODE_AUTH_TOKEN",
            "crates-io-auth-action",
            "publish-crates",
        ] {
            assert!(!text.contains(needle), "{rel} must not hold `{needle}`");
        }
        for run in workflow_run_commands(&parse_workflow(&rel)) {
            for needle in ["cargo publish", "npm publish"] {
                assert!(
                    !run.contains(needle),
                    "{rel}: the maintainer publishes by hand, not CI: {run}"
                );
            }
        }
    }
    assert!(checked > 1, "no workflow was read from {}", dir.display());
}

/// Each pull request checks the publish order, so a new crate cannot reach
/// release day with no `publish = false` and no place in the order.
#[test]
fn lint_checks_the_publish_plan_on_each_pull_request() {
    let ci = parse_workflow(CI);
    let runs = ci["jobs"]["lint"]["steps"]
        .as_sequence()
        .into_iter()
        .flatten()
        .filter_map(|step| step.get("run").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        runs.contains("cargo xtask check crate-packaging --plan-only"),
        "the lint job must run the plan check"
    );
}
