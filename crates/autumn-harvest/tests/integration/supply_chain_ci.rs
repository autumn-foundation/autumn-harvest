//! Supply-chain CI guard (issue #1826). No DB, no feature gate.
//!
//! Five parts, each checked here:
//!
//! - A daily `cargo deny check advisories` scan. New RUSTSEC advisories land
//!   with no code change, so the change-gated CI job does not see them.
//! - A SHA pin on every `uses:`. `cargo xtask audit action-sha-pin` checks each
//!   line in the `lint` job. This file checks that the job runs it, and that
//!   its fixtures pass.
//! - A Dependabot file for `cargo`, `github-actions` and `docker`.
//! - A release that builds auditable binaries, a `CycloneDX` SBOM, a Sigstore
//!   signature and GitHub artifact attestations.
//! - A worker image that the release builds with no write token. A separate
//!   job pushes, signs and attests it by digest (issue #1989).
//!
//! The scan behaviour tests run `cargo xtask ci advisory-scan` with a stub
//! `cargo` and a stub `gh` first on `PATH`. The command reads the stub JSON
//! itself, so the tests also check its filters. They run on Linux only, as
//! the chaos watchdog tests do.

use super::ci_run_coverage::{parse_workflow, repo_root, workflow_crons, workflow_run_commands};
use serde_yaml::Value;

const SCAN_WORKFLOW: &str = ".github/workflows/advisory-scan.yml";
/// The module of the scan. A pull request that changes it runs the scan.
const SCAN_MODULE: &str = "xtask/src/ci/advisory_scan.rs";
/// The command that the scan step runs.
const SCAN_COMMAND: &str = "cargo xtask ci advisory-scan";
const CI_WORKFLOW: &str = ".github/workflows/ci.yml";
const RELEASE_WORKFLOW: &str = ".github/workflows/release.yml";
/// The unprivileged steps of `release.yml` (`cargo xtask ci release`).
const RELEASE_MODULE: &str = "xtask/src/ci/release.rs";
const DEPENDABOT: &str = ".github/dependabot.yml";
const SHA_PIN_AUDIT: &str = "cargo xtask audit action-sha-pin";

/// The alert issue title. The scan finds its open alert by this exact title.
#[cfg(target_os = "linux")]
const ALERT_TITLE: &str = "Advisory scan: cargo deny check advisories failed";

// ── Shared readers ──────────────────────────────────────────────────────────

/// The steps of job `name`. Panics when the job or its steps are missing.
fn job_steps<'a>(doc: &'a Value, file: &str, name: &str) -> &'a Vec<Value> {
    doc.get("jobs")
        .and_then(|jobs| jobs.get(name))
        .and_then(|job| job.get("steps"))
        .and_then(Value::as_sequence)
        .unwrap_or_else(|| panic!("{file} must have a `{name}` job with steps"))
}

/// The job `name`. Panics when it is missing.
fn job<'a>(doc: &'a Value, file: &str, name: &str) -> &'a Value {
    doc.get("jobs")
        .and_then(|jobs| jobs.get(name))
        .unwrap_or_else(|| panic!("{file} must have a `{name}` job"))
}

/// The string value at `key` in `node`, if any.
fn text<'a>(node: &'a Value, key: &str) -> Option<&'a str> {
    node.get(key).and_then(Value::as_str)
}

/// The `uses:` value of a step, without its `@ref`.
fn action_of(step: &Value) -> Option<&str> {
    text(step, "uses").map(|u| u.split('@').next().unwrap_or(u))
}

/// Every step of every job in a parsed workflow.
fn all_steps(doc: &Value) -> Vec<&Value> {
    doc.get("jobs")
        .and_then(Value::as_mapping)
        .into_iter()
        .flat_map(|jobs| jobs.values())
        .filter_map(|job| job.get("steps").and_then(Value::as_sequence))
        .flatten()
        .collect()
}

/// The `with.tool` input of each `taiki-e/install-action` step in `steps`
/// that installs `cargo-deny`.
fn cargo_deny_tools<'a>(steps: impl IntoIterator<Item = &'a Value>) -> Vec<&'a str> {
    steps
        .into_iter()
        .filter(|s| action_of(s) == Some("taiki-e/install-action"))
        .filter_map(|s| s.get("with").and_then(|w| text(w, "tool")))
        .filter(|tool| tool.starts_with("cargo-deny"))
        .collect()
}

/// The `matrix.include[].target` values of job `name`.
fn matrix_targets(doc: &Value, file: &str, name: &str) -> Vec<String> {
    job(doc, file, name)
        .get("strategy")
        .and_then(|s| s.get("matrix"))
        .and_then(|m| m.get("include"))
        .and_then(Value::as_sequence)
        .unwrap_or_else(|| panic!("{file} job `{name}` must have `strategy.matrix.include`"))
        .iter()
        .filter_map(|row| text(row, "target").map(str::to_string))
        .collect()
}

/// The permission `key` of `node`, if it is set.
fn permission<'a>(node: &'a Value, key: &str) -> Option<&'a str> {
    node.get("permissions").and_then(|p| text(p, key))
}

/// True when `step` uses `action` (any ref).
fn uses(step: &Value, action: &str) -> bool {
    action_of(step) == Some(action)
}

/// The joined `run:` text of job `name`.
fn job_runs(doc: &Value, file: &str, name: &str) -> String {
    job_steps(doc, file, name)
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The `needs:` list of job `name`.
/// Returns the source of the `cargo xtask ci release` module.
fn release_module() -> String {
    std::fs::read_to_string(repo_root().join(RELEASE_MODULE))
        .unwrap_or_else(|e| panic!("read {RELEASE_MODULE}: {e}"))
        // A Windows checkout has CRLF endings. The needles use LF.
        .replace("\r\n", "\n")
}

fn job_needs<'a>(doc: &'a Value, file: &str, name: &str) -> Vec<&'a str> {
    job(doc, file, name)
        .get("needs")
        .and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect()
}

// ── Daily advisory scan ─────────────────────────────────────────────────────

/// The scan must fire on its own cron, on demand, and on a pull request that
/// changes it. The pull request run proves one green run before merge.
#[test]
fn advisory_scan_runs_daily_on_demand_and_on_its_own_changes() {
    let doc = parse_workflow(SCAN_WORKFLOW);
    assert!(
        !workflow_crons(&doc).is_empty(),
        "{SCAN_WORKFLOW} must have an `on.schedule` cron"
    );
    let on = doc.get("on").expect("on");
    assert!(
        on.get("workflow_dispatch").is_some(),
        "{SCAN_WORKFLOW} must allow a manual run"
    );
    let paths: Vec<&str> = on
        .get("pull_request")
        .and_then(|pr| pr.get("paths"))
        .and_then(Value::as_sequence)
        .unwrap_or_else(|| panic!("{SCAN_WORKFLOW} must run on `pull_request` with `paths`"))
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for path in [SCAN_WORKFLOW, SCAN_MODULE, "deny.toml"] {
        assert!(
            paths.contains(&path),
            "{SCAN_WORKFLOW} must run on a pull request that changes {path}; paths: {paths:?}"
        );
    }
}

/// The scan opens issues and reads the code. It needs nothing else.
#[test]
fn advisory_scan_has_least_privilege() {
    let doc = parse_workflow(SCAN_WORKFLOW);
    let perms = doc
        .get("permissions")
        .and_then(Value::as_mapping)
        .unwrap_or_else(|| panic!("{SCAN_WORKFLOW} must set top-level `permissions`"));
    let mut granted: Vec<(String, String)> = perms
        .iter()
        .map(|(k, v)| {
            (
                k.as_str().unwrap_or_default().to_string(),
                v.as_str().unwrap_or_default().to_string(),
            )
        })
        .collect();
    granted.sort();
    assert_eq!(
        granted,
        vec![
            ("contents".to_string(), "read".to_string()),
            ("issues".to_string(), "write".to_string()),
        ],
        "{SCAN_WORKFLOW} must grant `contents: read` and `issues: write` only"
    );
}

/// The scan step runs the xtask command. It alerts on the cron run only, so a
/// pull request run never opens an issue. A pull request run gets no token,
/// so its scan cannot write one either.
#[test]
fn advisory_scan_alerts_on_scheduled_runs_only() {
    let doc = parse_workflow(SCAN_WORKFLOW);
    let steps = job_steps(&doc, SCAN_WORKFLOW, "scan");
    let scan = steps
        .iter()
        .find(|s| text(s, "run").is_some_and(|r| r.trim() == SCAN_COMMAND))
        .unwrap_or_else(|| panic!("{SCAN_WORKFLOW} must have a step that runs `{SCAN_COMMAND}`"));
    let alert = scan
        .get("env")
        .and_then(|e| text(e, "ADVISORY_ALERT"))
        .unwrap_or_default();
    assert_eq!(
        alert, "${{ github.event_name == 'schedule' }}",
        "the scan step must set ADVISORY_ALERT from the event name"
    );
    let token = scan
        .get("env")
        .and_then(|e| text(e, "GH_TOKEN"))
        .unwrap_or_default();
    assert_eq!(
        token, "${{ github.event_name == 'schedule' && github.token || '' }}",
        "only a scheduled run may hand the scan a token"
    );
    assert_eq!(
        text(scan, "id"),
        Some("scan"),
        "the report step reads this id"
    );
}

/// A red run that the scan did not report must still reach the issue. That
/// covers a failed setup step, a step timeout and a lost `gh` call. A step
/// timeout is a step failure, so `steps.scan.outcome` cannot tell these apart
/// from a reported finding. The scan's `reported` output can.
#[test]
fn advisory_scan_reports_an_unreported_failure() {
    let doc = parse_workflow(SCAN_WORKFLOW);
    let steps = job_steps(&doc, SCAN_WORKFLOW, "scan");
    let reports = steps.iter().any(|step| {
        let cond = text(step, "if").unwrap_or_default();
        let run = text(step, "run").unwrap_or_default();
        cond.contains("failure()")
            && cond.contains("github.event_name == 'schedule'")
            && cond.contains("steps.scan.outputs.reported != 'true'")
            && run.contains(&format!("{SCAN_COMMAND} run-failed"))
    });
    assert!(
        reports,
        "{SCAN_WORKFLOW} must have an `if: failure()` step for scheduled runs that runs \
         `{SCAN_COMMAND} run-failed` when the scan step did not report"
    );
}

/// A failed build leaves no xtask binary, so the report step cannot run it.
/// The build must be its own step, before the scan, so that failure is a red
/// run with no report. The report step then takes its fallback.
#[test]
fn advisory_scan_builds_xtask_before_the_scan() {
    let doc = parse_workflow(SCAN_WORKFLOW);
    let steps = job_steps(&doc, SCAN_WORKFLOW, "scan");
    let build = steps
        .iter()
        .position(|s| {
            text(s, "run").is_some_and(|r| r.contains("cargo build") && r.contains("-p xtask"))
        })
        .unwrap_or_else(|| panic!("{SCAN_WORKFLOW} must build xtask in its own step"));
    let scan = steps
        .iter()
        .position(|s| text(s, "id") == Some("scan"))
        .expect("the scan step");
    assert!(
        build < scan,
        "the build step must come before the scan step"
    );
    assert!(
        steps[..build]
            .iter()
            .any(|s| uses(s, "dtolnay/rust-toolchain")),
        "{SCAN_WORKFLOW} must install a toolchain before it builds xtask"
    );
}

/// A job timeout cancels the job, and then no `if: failure()` step runs. Step
/// timeouts must sum to less than the job timeout (the issue #1790 lesson).
#[test]
fn advisory_scan_steps_time_out_before_the_job() {
    let doc = parse_workflow(SCAN_WORKFLOW);
    let job_limit = job(&doc, SCAN_WORKFLOW, "scan")
        .get("timeout-minutes")
        .and_then(Value::as_u64)
        .expect("the scan job must set `timeout-minutes`");
    let total: u64 = job_steps(&doc, SCAN_WORKFLOW, "scan")
        .iter()
        .map(|step| {
            step.get("timeout-minutes")
                .and_then(Value::as_u64)
                .unwrap_or_else(|| panic!("step {step:?} must set `timeout-minutes`"))
        })
        .sum();
    assert!(
        total < job_limit,
        "the step timeouts sum to {total} min, which must be under the {job_limit}-min job timeout"
    );
}

/// The daily scan and the CI gate must run the same `cargo-deny`. A version
/// change can change `[advisories]` defaults, as `deny.toml` records.
#[test]
fn advisory_scan_and_ci_gate_pin_the_same_cargo_deny() {
    let scan = parse_workflow(SCAN_WORKFLOW);
    let ci = parse_workflow(CI_WORKFLOW);
    let scan_tools = cargo_deny_tools(job_steps(&scan, SCAN_WORKFLOW, "scan"));
    let ci_tools = cargo_deny_tools(job_steps(&ci, CI_WORKFLOW, "dependency-audit"));
    assert_eq!(scan_tools.len(), 1, "{SCAN_WORKFLOW}: {scan_tools:?}");
    assert_eq!(ci_tools.len(), 1, "{CI_WORKFLOW}: {ci_tools:?}");
    let version = scan_tools[0];
    assert!(
        version.starts_with("cargo-deny@") && version["cargo-deny@".len()..].contains('.'),
        "pin an exact cargo-deny version, not a range: {version}"
    );
    assert_eq!(scan_tools, ci_tools, "the scan and the CI gate disagree");
    let ci_runs = workflow_run_commands(&ci);
    assert!(
        ci_runs
            .iter()
            .any(|r| r.contains("cargo deny --all-features") && r.contains(" check")),
        "{CI_WORKFLOW} `dependency-audit` must still run `cargo deny --all-features check`"
    );
}

// ── Scan behaviour (stub `cargo` and `gh`) ──────────────────────────────────

/// The canned answers that the stubs give.
#[cfg(target_os = "linux")]
struct Stub {
    /// Exit code of `cargo deny`.
    deny_exit: i32,
    /// Output of `cargo deny`.
    deny_output: String,
    /// JSON of the open-issue listing, or `None` to fail as an API error does.
    issues: Option<String>,
    /// Value of `ADVISORY_ALERT`.
    alert: bool,
    /// The command argument, if any.
    arg: Option<&'static str>,
    /// When true, each `gh issue` write fails as an API error does.
    write_fails: bool,
}

#[cfg(target_os = "linux")]
impl Stub {
    /// A scheduled scan with exit code `deny_exit` and no open issue.
    fn scheduled(deny_exit: i32) -> Self {
        Self {
            deny_exit,
            deny_output: if deny_exit == 0 {
                "advisories ok\n".to_string()
            } else {
                "error[vulnerability]: RUSTSEC-2099-0001 bad crate\n\
                 error[unsound]: RUSTSEC-2099-0002 worse crate\n\
                 error[vulnerability]: RUSTSEC-2099-0001 bad crate (second path)\n\
                 advisories FAILED\n"
                    .to_string()
            },
            issues: Some("[]".to_string()),
            alert: true,
            arg: None,
            write_fails: false,
        }
    }

    /// The same stub with one open issue of this number and title.
    fn with_issue(mut self, number: u32, title: &str) -> Self {
        self.issues = Some(format!(r#"[{{"number":{number},"title":"{title}"}}]"#));
        self
    }
}

/// The result of one scan run against the stubs.
#[cfg(target_os = "linux")]
struct Outcome {
    code: Option<i32>,
    stdout: String,
    /// One line for each `gh` call. Newlines in arguments become spaces.
    gh: Vec<String>,
    /// One line for each `cargo` call.
    cargo: Vec<String>,
    /// The last `--body-file` content passed to `gh`.
    body: String,
    /// The step outputs that the scan wrote to `GITHUB_OUTPUT`.
    outputs: String,
}

#[cfg(target_os = "linux")]
impl Outcome {
    fn called(&self, prefix: &str) -> bool {
        self.gh.iter().any(|c| c.starts_with(prefix))
    }

    fn wrote_an_issue(&self) -> bool {
        ["issue create", "issue comment", "issue close"]
            .iter()
            .any(|p| self.called(p))
    }

    /// True when the scan told the workflow that it reported this run.
    fn reported(&self) -> bool {
        self.outputs.lines().any(|l| l == "reported=true")
    }
}

/// Runs the scan command with stub `cargo` and `gh` first on `PATH`.
#[cfg(target_os = "linux")]
fn run_scan(stub: &Stub) -> Outcome {
    let mut cmd = crate::xtask_bin::xtask();
    cmd.args(["ci", "advisory-scan"]);
    if let Some(arg) = stub.arg {
        cmd.arg(arg);
    }
    run_stubbed(stub, cmd)
}

/// Runs `cmd` with stub `cargo` and `gh` first on `PATH` and the runner
/// variables set.
#[cfg(target_os = "linux")]
fn run_stubbed(stub: &Stub, mut cmd: std::process::Command) -> Outcome {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let write_stub = |name: &str, body: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, body).expect("write stub");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod stub");
    };
    // A file, not an env var: one env string is capped at 128 KiB.
    std::fs::write(dir.path().join("deny-output.txt"), &stub.deny_output)
        .expect("write deny output");
    write_stub(
        "cargo",
        r#"#!/usr/bin/env bash
printf '%s\n' "$*" >> "$STUB_DIR/cargo.log"
cat "$STUB_DIR/deny-output.txt"
exit "$STUB_DENY_EXIT"
"#,
    );
    write_stub(
        "gh",
        r#"#!/usr/bin/env bash
printf '%s' "$*" | tr '\n' ' ' >> "$STUB_DIR/gh.log"
echo >> "$STUB_DIR/gh.log"
prev=
for arg in "$@"; do
  if [ "$prev" = --body-file ]; then cp "$arg" "$STUB_DIR/body.txt"; fi
  prev="$arg"
done
if [ "$1" = api ]; then
  if [ "$STUB_ISSUES_FAIL" = 1 ]; then echo "HTTP 502" >&2; exit 1; fi
  printf '%s\n' "$STUB_ISSUES"
fi
if [ "$1" = issue ] && [ "$STUB_WRITE_FAIL" = 1 ]; then echo "HTTP 502" >&2; exit 1; fi
"#,
    );

    let path = format!(
        "{}:{}",
        dir.path().display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let output = cmd
        .env("PATH", path)
        .env("GITHUB_REPOSITORY", "owner/repo")
        .env("GITHUB_SERVER_URL", "https://github.com")
        .env("GITHUB_RUN_ID", "4242")
        .env("ADVISORY_ALERT", if stub.alert { "true" } else { "false" })
        .env("STUB_DIR", dir.path())
        .env("STUB_DENY_EXIT", stub.deny_exit.to_string())
        .env("STUB_ISSUES", stub.issues.as_deref().unwrap_or_default())
        .env(
            "STUB_ISSUES_FAIL",
            if stub.issues.is_none() { "1" } else { "0" },
        )
        .env("STUB_WRITE_FAIL", if stub.write_fails { "1" } else { "0" })
        .env("GITHUB_OUTPUT", dir.path().join("outputs.txt"))
        .output()
        .expect("run the scan");
    let lines = |name: &str| -> Vec<String> {
        std::fs::read_to_string(dir.path().join(name))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    };
    Outcome {
        code: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        gh: lines("gh.log"),
        cargo: lines("cargo.log"),
        body: std::fs::read_to_string(dir.path().join("body.txt")).unwrap_or_default(),
        outputs: std::fs::read_to_string(dir.path().join("outputs.txt")).unwrap_or_default(),
    }
}

/// The scan runs the same command as the CI gate, scoped to advisories.
#[cfg(target_os = "linux")]
#[test]
fn scan_runs_cargo_deny_check_advisories() {
    let out = run_scan(&Stub::scheduled(0));
    assert_eq!(out.code, Some(0), "gh: {:?}", out.gh);
    assert_eq!(
        out.cargo,
        vec!["deny --all-features --color never check advisories".to_string()],
        "the scan must run exactly one cargo deny scan"
    );
    assert!(
        out.stdout.contains("advisories ok"),
        "the log must show the scan: {}",
        out.stdout
    );
}

#[cfg(target_os = "linux")]
#[test]
fn scan_is_silent_when_clean_and_no_alert_is_open() {
    let out = run_scan(&Stub::scheduled(0));
    assert_eq!(out.code, Some(0), "gh: {:?}", out.gh);
    assert!(!out.wrote_an_issue(), "gh: {:?}", out.gh);
    assert!(out.reported(), "outputs: {:?}", out.outputs);
}

/// The lookup reads every page and counts only issues that this workflow
/// opened. A person can open an issue with the same title, and the scan
/// must not comment on it or close it.
#[cfg(target_os = "linux")]
#[test]
fn scan_looks_up_only_its_own_open_issues() {
    let out = run_scan(&Stub::scheduled(1));
    let api = out
        .gh
        .iter()
        .find(|c| c.starts_with("api "))
        .unwrap_or_else(|| panic!("no issue lookup; gh: {:?}", out.gh));
    for needle in [
        "--paginate",
        "repos/owner/repo/issues",
        "state=open",
        "creator=github-actions[bot]",
    ] {
        assert!(api.contains(needle), "lookup lacks {needle:?}: {api}");
    }
}

/// The issue listing also holds pull requests. A pull request with the alert
/// title is not the alert.
#[cfg(target_os = "linux")]
#[test]
fn scan_ignores_a_pull_request_with_the_alert_title() {
    let mut stub = Stub::scheduled(1);
    stub.issues = Some(format!(
        r#"[{{"number":9,"title":"{ALERT_TITLE}","pull_request":{{}}}}]"#
    ));
    let out = run_scan(&stub);
    assert!(out.called("issue create"), "gh: {:?}", out.gh);
    assert!(!out.called("issue comment 9"), "gh: {:?}", out.gh);
}

/// A stale open alert would teach people to ignore the next one.
#[cfg(target_os = "linux")]
#[test]
fn scan_closes_the_open_alert_after_a_clean_run() {
    let out = run_scan(&Stub::scheduled(0).with_issue(31, ALERT_TITLE));
    assert_eq!(out.code, Some(0), "gh: {:?}", out.gh);
    let close = out
        .gh
        .iter()
        .find(|c| c.starts_with("issue close 31"))
        .unwrap_or_else(|| panic!("no close; gh: {:?}", out.gh));
    assert!(
        close.contains("actions/runs/4242"),
        "link the clean run: {close}"
    );
    assert!(out.reported(), "outputs: {:?}", out.outputs);
}

/// A finding opens an issue that names each advisory once and links the run.
/// The run is also red.
#[cfg(target_os = "linux")]
#[test]
fn scan_opens_an_issue_for_a_finding() {
    let out = run_scan(&Stub::scheduled(1));
    assert_eq!(out.code, Some(1), "the run must be red; gh: {:?}", out.gh);
    let create = out
        .gh
        .iter()
        .find(|c| c.starts_with("issue create"))
        .unwrap_or_else(|| panic!("no issue opened; gh: {:?}", out.gh));
    assert!(create.contains(ALERT_TITLE), "{create}");
    assert!(
        out.body.contains("RUSTSEC-2099-0001 RUSTSEC-2099-0002"),
        "the body must list each advisory id once, sorted: {}",
        out.body
    );
    assert!(out.body.contains("actions/runs/4242"), "{}", out.body);
    assert!(
        out.body.contains("advisories FAILED"),
        "the body must quote the scan: {}",
        out.body
    );
    assert!(out.reported(), "outputs: {:?}", out.outputs);
}

/// A second finding goes on the open issue, so one problem gives one issue.
#[cfg(target_os = "linux")]
#[test]
fn scan_comments_on_the_open_alert_instead_of_a_duplicate() {
    let out = run_scan(&Stub::scheduled(1).with_issue(31, ALERT_TITLE));
    assert_eq!(out.code, Some(1), "gh: {:?}", out.gh);
    assert!(out.called("issue comment 31"), "gh: {:?}", out.gh);
    assert!(!out.called("issue create"), "gh: {:?}", out.gh);
}

/// Only an exact title match is the open alert.
#[cfg(target_os = "linux")]
#[test]
fn scan_ignores_an_open_issue_with_a_similar_title() {
    let out = run_scan(&Stub::scheduled(1).with_issue(31, &format!("{ALERT_TITLE} (old)")));
    assert!(out.called("issue create"), "gh: {:?}", out.gh);
    assert!(!out.called("issue comment 31"), "gh: {:?}", out.gh);
}

/// A pull request run must not write to issues. Its exit code is still the
/// scan's, so a finding still turns the check red.
#[cfg(target_os = "linux")]
#[test]
fn scan_without_alert_only_reports_its_exit_code() {
    for exit in [0, 1] {
        let mut stub = Stub::scheduled(exit);
        stub.alert = false;
        let out = run_scan(&stub);
        assert_eq!(out.code, Some(exit), "gh: {:?}", out.gh);
        assert!(
            out.gh.is_empty(),
            "no gh call without ADVISORY_ALERT: {:?}",
            out.gh
        );
    }
}

/// An API error must turn the run red with no issue write. It must not read
/// as "no open alert", which would open a duplicate.
#[cfg(target_os = "linux")]
#[test]
fn scan_fails_closed_when_the_issue_query_fails() {
    for exit in [0, 1] {
        let mut stub = Stub::scheduled(exit);
        stub.issues = None;
        let out = run_scan(&stub);
        assert_ne!(out.code, Some(0), "gh: {:?}", out.gh);
        assert!(!out.wrote_an_issue(), "gh: {:?}", out.gh);
        assert!(!out.reported(), "a lost lookup is not a report");
    }
}

/// A failed issue write must turn the run red and leave `reported` unset.
/// The workflow's report step then tries again.
#[cfg(target_os = "linux")]
#[test]
fn scan_fails_closed_when_an_issue_write_fails() {
    let cases = [
        ("create", Stub::scheduled(1)),
        ("comment", Stub::scheduled(1).with_issue(31, ALERT_TITLE)),
        ("close", Stub::scheduled(0).with_issue(31, ALERT_TITLE)),
    ];
    for (write, mut stub) in cases {
        stub.write_fails = true;
        let out = run_scan(&stub);
        assert_ne!(out.code, Some(0), "{write}: gh: {:?}", out.gh);
        assert!(
            out.called(&format!("issue {write}")),
            "{write}: gh: {:?}",
            out.gh
        );
        assert!(!out.reported(), "{write}: a lost write is not a report");
    }
}

/// A typo in the mode must not run a full scan in its place.
#[cfg(target_os = "linux")]
#[test]
fn scan_rejects_an_unknown_argument() {
    let mut stub = Stub::scheduled(0);
    stub.arg = Some("run-faild");
    let out = run_scan(&stub);
    assert_eq!(out.code, Some(2), "gh: {:?}", out.gh);
    assert!(out.cargo.is_empty(), "no scan: {:?}", out.cargo);
    assert!(out.gh.is_empty(), "no gh call: {:?}", out.gh);
}

/// GitHub caps an issue body at 65536 characters. The scan quotes the tail
/// of a long scan output, so the alert still posts.
#[cfg(target_os = "linux")]
#[test]
fn scan_truncates_a_long_report() {
    let mut stub = Stub::scheduled(1);
    stub.deny_output = format!("{}\nRUSTSEC-2099-0003 last line\n", "x".repeat(200_000));
    let out = run_scan(&stub);
    assert!(out.called("issue create"), "gh: {:?}", out.gh);
    assert!(
        out.body.chars().count() < 65_536,
        "body is {} characters",
        out.body.chars().count()
    );
    assert!(
        out.body.contains("RUSTSEC-2099-0003 last line"),
        "keep the tail"
    );
}

/// In `run-failed` mode the command reports a red run on the alert issue.
/// It does not scan, because the scan or its setup is what failed.
#[cfg(target_os = "linux")]
#[test]
fn scan_run_failed_mode_reports_the_run() {
    let mut stub = Stub::scheduled(0);
    stub.arg = Some("run-failed");
    let out = run_scan(&stub);
    assert_eq!(out.code, Some(0), "gh: {:?}", out.gh);
    assert!(
        out.cargo.is_empty(),
        "no scan in run-failed mode: {:?}",
        out.cargo
    );
    assert!(out.called("issue create"), "gh: {:?}", out.gh);
    assert!(out.body.contains("actions/runs/4242"), "{}", out.body);

    let out = run_scan(&Stub {
        arg: Some("run-failed"),
        ..Stub::scheduled(0).with_issue(31, ALERT_TITLE)
    });
    assert!(out.called("issue comment 31"), "gh: {:?}", out.gh);
}

/// The `run:` text of the scan job's `if: failure()` step.
#[cfg(target_os = "linux")]
fn report_step_run() -> String {
    let doc = parse_workflow(SCAN_WORKFLOW);
    job_steps(&doc, SCAN_WORKFLOW, "scan")
        .iter()
        .filter(|step| text(step, "if").is_some_and(|cond| cond.contains("failure()")))
        .find_map(|step| text(step, "run"))
        .expect("an `if: failure()` step with a `run:`")
        .to_string()
}

/// Runs the report step in an empty directory, as after a failed checkout.
/// The shell options are the ones that GitHub Actions gives a `run:` step.
#[cfg(target_os = "linux")]
fn run_report_step_without_checkout(stub: &Stub) -> Outcome {
    let empty = tempfile::tempdir().expect("tempdir");
    let mut cmd = std::process::Command::new("bash");
    cmd.args(["--noprofile", "--norc", "-eo", "pipefail", "-c"])
        .arg(report_step_run())
        .current_dir(empty.path());
    run_stubbed(stub, cmd)
}

/// With no checkout there is no xtask binary. The report step must still
/// post the red run on the alert issue, without a duplicate.
#[cfg(target_os = "linux")]
#[test]
fn advisory_scan_report_step_works_without_checkout() {
    let out = run_report_step_without_checkout(&Stub::scheduled(0));
    assert_eq!(out.code, Some(0), "gh: {:?}", out.gh);
    assert!(out.cargo.is_empty(), "no scan: {:?}", out.cargo);
    let create = out
        .gh
        .iter()
        .find(|c| c.starts_with("issue create"))
        .unwrap_or_else(|| panic!("no issue opened; gh: {:?}", out.gh));
    assert!(
        create.contains(ALERT_TITLE) && create.contains("actions/runs/4242"),
        "the issue must use the alert title and link the run: {create}"
    );

    let out = run_report_step_without_checkout(&Stub::scheduled(0).with_issue(31, ALERT_TITLE));
    assert!(out.called("issue comment 31"), "gh: {:?}", out.gh);
    assert!(!out.called("issue create"), "gh: {:?}", out.gh);
}

// ── SHA pins ────────────────────────────────────────────────────────────────

/// The pin lint is the enforcement of "every `uses:` references a SHA". The
/// `lint` job must run its self-test and its full scan.
#[test]
fn lint_job_runs_the_sha_pin_audit() {
    let doc = parse_workflow(CI_WORKFLOW);
    let runs: Vec<&str> = job_steps(&doc, CI_WORKFLOW, "lint")
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect();
    let lines: Vec<&str> = runs.iter().flat_map(|r| r.lines()).map(str::trim).collect();
    assert!(
        lines.contains(&format!("{SHA_PIN_AUDIT} --self-test").as_str()),
        "the lint job must run `{SHA_PIN_AUDIT} --self-test`"
    );
    assert!(
        lines.contains(&SHA_PIN_AUDIT),
        "the lint job must run `{SHA_PIN_AUDIT}`"
    );
}

/// The pin lint decides each form as its fixtures expect, and the tree has no
/// unpinned `uses:`. A lint that passed its CI step while broken would let a
/// tag pin through.
#[test]
fn sha_pin_audit_passes_its_fixtures_and_the_tree() {
    for args in [
        &["audit", "action-sha-pin", "--self-test"][..],
        &["audit", "action-sha-pin"],
    ] {
        let output = crate::xtask_bin::xtask()
            .args(args)
            .output()
            .expect("run cargo xtask audit action-sha-pin");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "`cargo xtask {}` failed:\n{stdout}{}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            stdout.contains(", 0 wrong") || stdout.contains(", 0 unpinned"),
            "`cargo xtask {}` printed no clean summary:\n{stdout}",
            args.join(" ")
        );
    }
}

/// A SHA pin drops what a branch ref implied. `dtolnay/rust-toolchain@stable`
/// takes its toolchain from the ref, and `taiki-e/install-action@git-cliff`
/// takes its tool from the ref. A pinned step must name them as inputs.
#[test]
fn pinned_ref_actions_name_their_inputs() {
    let dir = repo_root().join(".github/workflows");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .expect("read workflows")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "yml" || x == "yaml"))
        .collect();
    files.sort();
    let mut missing = Vec::new();
    for path in files {
        let rel = format!(
            ".github/workflows/{}",
            path.file_name().unwrap().to_string_lossy()
        );
        let doc = parse_workflow(&rel);
        for step in all_steps(&doc) {
            let input = match action_of(step) {
                Some("dtolnay/rust-toolchain") => "toolchain",
                Some("taiki-e/install-action") => "tool",
                _ => continue,
            };
            if step.get("with").and_then(|w| text(w, input)).is_none() {
                missing.push(format!(
                    "{rel}: {} needs `with.{input}`",
                    text(step, "uses").unwrap()
                ));
            }
        }
    }
    assert!(missing.is_empty(), "{missing:#?}");
}

// ── Dependabot ──────────────────────────────────────────────────────────────

/// Dependabot must watch both ecosystems, and open each pull request against
/// `trunk-dev`. `trunk` is the release branch.
#[test]
fn dependabot_watches_cargo_and_actions_on_trunk_dev() {
    let doc = parse_workflow(DEPENDABOT);
    assert_eq!(doc.get("version").and_then(Value::as_u64), Some(2));
    let updates = doc
        .get("updates")
        .and_then(Value::as_sequence)
        .unwrap_or_else(|| panic!("{DEPENDABOT} must have `updates`"));
    let dirs_of = |eco: &str| -> Vec<String> {
        updates
            .iter()
            .filter(|u| text(u, "package-ecosystem") == Some(eco))
            .flat_map(|u| {
                let one = text(u, "directory").map(str::to_string);
                let many = u
                    .get("directories")
                    .and_then(Value::as_sequence)
                    .into_iter()
                    .flatten()
                    .filter_map(|d| d.as_str().map(str::to_string));
                one.into_iter().chain(many).collect::<Vec<_>>()
            })
            .collect()
    };
    let cargo = dirs_of("cargo");
    assert!(
        cargo.contains(&"/".to_string()),
        "cargo must watch `/`: {cargo:?}"
    );
    let actions = dirs_of("github-actions");
    assert!(
        actions.contains(&"/".to_string()),
        "github-actions must watch `/`: {actions:?}"
    );
    for update in updates {
        let eco = text(update, "package-ecosystem").unwrap_or("?");
        assert_eq!(
            text(update, "target-branch"),
            Some("trunk-dev"),
            "{eco}: every update must target trunk-dev"
        );
        assert!(
            update
                .get("schedule")
                .and_then(|s| text(s, "interval"))
                .is_some(),
            "{eco}: every update must set `schedule.interval`"
        );
    }
}

// ── Release: auditable build, SBOM, signature, attestations ─────────────────

/// A tag push releases. A manual run and a pull request that changes the
/// workflow are dry runs.
#[test]
fn release_runs_on_tags_and_as_a_dry_run() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let on = doc.get("on").expect("on");
    assert!(
        on.get("push").and_then(|p| p.get("tags")).is_some(),
        "tag push"
    );
    assert!(on.get("workflow_dispatch").is_some(), "manual dry run");
    let paths: Vec<&str> = on
        .get("pull_request")
        .and_then(|pr| pr.get("paths"))
        .and_then(Value::as_sequence)
        .unwrap_or_else(|| panic!("{RELEASE_WORKFLOW} must run on `pull_request` with `paths`"))
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(paths.contains(&RELEASE_WORKFLOW), "paths: {paths:?}");
    assert_eq!(
        permission(&doc, "contents"),
        Some("read"),
        "the default token must be read-only; a job asks for more"
    );
}

/// The build runs third-party `build.rs` code, so it must not hold a token
/// that can sign or attest. It builds with `cargo auditable` and writes a
/// `CycloneDX` SBOM for the same package and target.
#[test]
fn release_builds_auditable_binaries_and_an_sbom() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let binaries = job(&doc, RELEASE_WORKFLOW, "binaries");
    for key in ["id-token", "attestations", "contents"] {
        assert_ne!(
            permission(binaries, key),
            Some("write"),
            "binaries: `{key}: write`"
        );
    }
    assert!(
        binaries.get("permissions").is_some(),
        "binaries must set `permissions` so it cannot inherit a wider default"
    );
    let runs: Vec<&str> = job_steps(&doc, RELEASE_WORKFLOW, "binaries")
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect();
    let joined = runs.join("\n");
    for needle in [
        "cargo xtask ci release build",
        "cargo xtask ci release sbom",
    ] {
        assert!(
            joined.contains(needle),
            "binaries must run `{needle}`:\n{joined}"
        );
    }
    let module = release_module();
    for needle in [
        "\"auditable\",\n    \"build\",\n    \"--release\",\n    \"--locked\",\n    \"-p\",\n    CLI_PACKAGE,",
        "pub const CLI_PACKAGE: &str = \"autumn-harvest-cli\";",
        ".args(AUDITABLE_BUILD)\n        .args([\"--target\", &target])",
        ".args([\"cyclonedx\", \"--manifest-path\"])",
        ".args([\"--format\", \"json\", \"--spec-version\", \"1.5\", \"--target\"])",
    ] {
        assert!(
            module.contains(needle),
            "{RELEASE_MODULE} must hold `{needle}`"
        );
    }
    let targets = matrix_targets(&doc, RELEASE_WORKFLOW, "binaries");
    for target in [
        "x86_64-unknown-linux-gnu",
        "aarch64-apple-darwin",
        "x86_64-pc-windows-msvc",
    ] {
        assert!(
            targets.contains(&target.to_string()),
            "targets: {targets:?}"
        );
    }
}

/// The windows-2025-vs2026 image 20261207 cannot start bash from the
/// install-action wrapper. So the Windows leg installs the release tools with
/// `cargo install`. Both routes must install the same versions.
#[test]
fn release_windows_leg_installs_the_same_tools_without_install_action() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let steps = job_steps(&doc, RELEASE_WORKFLOW, "binaries");
    let install: Vec<&Value> = steps
        .iter()
        .filter(|s| action_of(s) == Some("taiki-e/install-action"))
        .collect();
    assert_eq!(install.len(), 1, "binaries: one install-action step");
    assert_eq!(
        text(install[0], "if"),
        Some("runner.os != 'Windows'"),
        "install-action must skip the Windows leg"
    );
    let tools = install[0]
        .get("with")
        .and_then(|w| text(w, "tool"))
        .expect("install-action names its tools");
    let windows = steps
        .iter()
        .find(|s| text(s, "if") == Some("runner.os == 'Windows'") && text(s, "run").is_some())
        .and_then(|s| text(s, "run"))
        .expect("binaries must install the release tools on Windows");
    assert_eq!(windows, "cargo xtask ci release install-tools");
    let module = release_module();
    assert!(
        module.contains(".args([\"install\", \"--locked\", tool, \"--version\", version])"),
        "{RELEASE_MODULE} must run `cargo install --locked <tool> --version <version>`"
    );
    for tool in tools.split(',') {
        let (name, version) = tool
            .split_once('@')
            .unwrap_or_else(|| panic!("`{tool}` must pin a version"));
        let constant = name.trim_start_matches("cargo-").to_uppercase();
        let line = format!("pub const CARGO_{constant}: &str = \"{version}\";");
        assert!(
            module.contains(&line),
            "{RELEASE_MODULE} must pin `{line}` to match install-action"
        );
        assert!(
            module.contains(&format!("(\"{name}\", CARGO_{constant})")),
            "{RELEASE_MODULE} must install {name}"
        );
    }
}

/// Each CLI archive ships both license texts (issue #1990). The workspace
/// declares `MIT OR Apache-2.0`, and both licenses require the text with a copy.
#[test]
fn release_archive_ships_both_license_texts() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let package = job_steps(&doc, RELEASE_WORKFLOW, "binaries")
        .iter()
        .find(|s| text(s, "name") == Some("Package the archive"))
        .and_then(|s| text(s, "run"))
        .expect("binaries must have a `Package the archive` step with a `run`");
    assert_eq!(package, "cargo xtask ci release package");
    let module = release_module();
    assert!(
        module.contains(
            "pub const ARCHIVE_DOCS: [&str; 3] = [\"README.md\", \"LICENSE-MIT\", \"LICENSE-APACHE\"];"
        ),
        "{RELEASE_MODULE}: the archive must hold both license texts"
    );
}

/// Signing is keyless and verified in the same job. Provenance and the SBOM
/// are attested against the archive digest, on a tag push only.
/// `gh attestation verify --repo` accepts any run of this repository, so a
/// dry-run attestation would verify like a release.
#[test]
fn release_signs_verifies_and_attests_each_archive() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let sign = job(&doc, RELEASE_WORKFLOW, "sign");
    assert_eq!(
        permission(sign, "id-token"),
        Some("write"),
        "keyless signing needs OIDC"
    );
    assert_eq!(permission(sign, "attestations"), Some("write"));
    assert_ne!(permission(sign, "contents"), Some("write"));
    assert_eq!(
        matrix_targets(&doc, RELEASE_WORKFLOW, "sign"),
        matrix_targets(&doc, RELEASE_WORKFLOW, "binaries"),
        "sign must cover every built target"
    );
    let cond = text(sign, "if").unwrap_or_default();
    for needle in [
        "github.event.pull_request.head.repo.full_name == github.repository",
        "github.actor != 'dependabot[bot]'",
        "needs.validate.result == 'success'",
    ] {
        assert!(
            cond.contains(needle),
            "sign must gate on `{needle}`: {cond}"
        );
    }
    let steps = job_steps(&doc, RELEASE_WORKFLOW, "sign");
    assert!(steps.iter().any(|s| uses(s, "sigstore/cosign-installer")));
    for action in ["actions/attest-build-provenance", "actions/attest"] {
        let step = steps
            .iter()
            .find(|s| uses(s, action))
            .unwrap_or_else(|| panic!("sign must use {action}"));
        assert_eq!(
            text(step, "if"),
            Some("github.event_name == 'push'"),
            "{action} must run on a tag push only"
        );
    }
    let sbom = steps
        .iter()
        .find(|s| uses(s, "actions/attest"))
        .expect("attest");
    assert!(
        sbom.get("with")
            .and_then(|w| text(w, "sbom-path"))
            .is_some(),
        "actions/attest must attest the SBOM"
    );
    let joined: String = steps
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect::<Vec<_>>()
        .join("\n");
    for needle in [
        "cosign sign-blob --yes --bundle",
        "cosign verify-blob --bundle",
        "--certificate-identity",
        "--certificate-oidc-issuer https://token.actions.githubusercontent.com",
    ] {
        assert!(
            joined.contains(needle),
            "sign must run `{needle}`:\n{joined}"
        );
    }
}

/// Only a tag push publishes. It ships the archives with their SBOMs and
/// Sigstore bundles, after validation and signing.
#[test]
fn release_publishes_only_on_a_tag_push() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let release = job(&doc, RELEASE_WORKFLOW, "release");
    let cond = text(release, "if").unwrap_or_default();
    assert!(
        cond.contains("github.event_name == 'push'") && cond.contains("refs/tags/"),
        "release must run on a tag push only: {cond:?}"
    );
    let needs = job_needs(&doc, RELEASE_WORKFLOW, "release");
    for need in ["validate", "sign", "client", "sign-client"] {
        assert!(
            needs.contains(&need),
            "release must need `{need}`: {needs:?}"
        );
    }
    let checkout = job_steps(&doc, RELEASE_WORKFLOW, "release")
        .iter()
        .find(|s| uses(s, "actions/checkout"))
        .expect("a checkout step");
    assert_eq!(
        checkout
            .get("with")
            .and_then(|w| w.get("persist-credentials"))
            .and_then(Value::as_bool),
        Some(false),
        "the `contents: write` token must not stay in .git/config"
    );
    let runs = job_steps(&doc, RELEASE_WORKFLOW, "release")
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !runs.contains("npm") && !runs.contains("build-typescript-client"),
        "the job with `contents: write` must not run npm"
    );
    let publish = job_steps(&doc, RELEASE_WORKFLOW, "release")
        .iter()
        .find(|s| uses(s, "softprops/action-gh-release"))
        .expect("a softprops/action-gh-release step");
    let files = publish
        .get("with")
        .and_then(|w| text(w, "files"))
        .unwrap_or_default();
    for needle in [".tar.gz", ".cdx.json", ".sigstore.json", "SHA256SUMS"] {
        assert!(
            files.contains(needle),
            "the release must ship `{needle}`: {files}"
        );
    }
}

/// `npm` runs third-party install scripts, so the client builds in a job
/// that cannot write the repository.
#[test]
fn release_builds_the_client_without_a_write_token() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let client = job(&doc, RELEASE_WORKFLOW, "client");
    assert_eq!(permission(client, "contents"), Some("read"));
    for key in ["id-token", "attestations"] {
        assert_eq!(permission(client, key), None, "client: `{key}`");
    }
    let runs = job_steps(&doc, RELEASE_WORKFLOW, "client")
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(runs.contains("cargo xtask ci release client"), "{runs}");
    assert!(
        release_module().contains(".args([\"dev\", \"build-typescript-client\"])"),
        "{RELEASE_MODULE} must build the client with `cargo xtask dev build-typescript-client`"
    );
}

/// The client tarball is a release file too. It gets an SBOM, a verified
/// Sigstore signature and attestations, in a job that runs no npm.
#[test]
fn release_signs_and_attests_the_client_tarball() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let client_runs = job_steps(&doc, RELEASE_WORKFLOW, "client")
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        client_runs.contains("cargo xtask ci release client"),
        "the client job must run the release client step:\n{client_runs}"
    );
    assert!(
        release_module()
            .contains("\"sbom\",\n            \"--sbom-format\",\n            \"cyclonedx\","),
        "{RELEASE_MODULE} must write the client SBOM with `npm sbom --sbom-format cyclonedx`"
    );
    let sign = job(&doc, RELEASE_WORKFLOW, "sign-client");
    assert_eq!(permission(sign, "id-token"), Some("write"));
    assert_eq!(permission(sign, "attestations"), Some("write"));
    assert_ne!(permission(sign, "contents"), Some("write"));
    let steps = job_steps(&doc, RELEASE_WORKFLOW, "sign-client");
    assert!(
        !steps.iter().any(|s| uses(s, "actions/checkout")),
        "sign-client must run no repository code"
    );
    assert!(
        steps
            .iter()
            .any(|s| uses(s, "actions/attest-build-provenance"))
    );
    assert!(steps.iter().any(|s| uses(s, "actions/attest")));
    let runs = steps
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect::<Vec<_>>()
        .join("\n");
    for needle in [
        "cosign sign-blob --yes --bundle",
        "cosign verify-blob --bundle",
    ] {
        assert!(
            runs.contains(needle),
            "sign-client must run `{needle}`:\n{runs}"
        );
    }
    let sums = job_steps(&doc, RELEASE_WORKFLOW, "release")
        .iter()
        .filter_map(|s| text(s, "run"))
        .find(|r| r.contains("SHA256SUMS"))
        .expect("a SHA256SUMS step");
    assert!(
        sums.contains("*.tgz"),
        "SHA256SUMS must list the client: {sums}"
    );
}

/// `actions/attest` accepts a `CycloneDX` SBOM only with `bomFormat`,
/// `specVersion` and `serialNumber`. A dry run writes no attestation, so each
/// sign job checks the same rule first. The first dry run found this:
/// `SOURCE_DATE_EPOCH` makes `cargo cyclonedx` omit `serialNumber`.
#[test]
fn release_sboms_pass_the_attest_format_check() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    for name in ["sign", "sign-client"] {
        let check = job_steps(&doc, RELEASE_WORKFLOW, name)
            .iter()
            .find(|s| text(s, "name") == Some("Check the SBOM"))
            .unwrap_or_else(|| panic!("{name} must have a `Check the SBOM` step"));
        let run = text(check, "run").unwrap_or_default();
        for field in [".bomFormat", ".specVersion", ".serialNumber"] {
            assert!(
                run.contains(field),
                "{name}: the SBOM check must test `{field}`: {run}"
            );
        }
    }
    let binaries = job_steps(&doc, RELEASE_WORKFLOW, "binaries")
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !binaries.contains("SOURCE_DATE_EPOCH"),
        "SOURCE_DATE_EPOCH drops the SBOM `serialNumber`"
    );
}

/// Every check that can reject a tag runs in `validate`, and both sign jobs
/// wait for it. Otherwise a rejected tag leaves Rekor entries and
/// attestations for a release that never ships.
#[test]
fn release_runs_every_tag_gate_before_signing() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let validate = job_steps(&doc, RELEASE_WORKFLOW, "validate");
    let runs = validate
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        runs.contains("cargo xtask ci release check-tag"),
        "validate must run the tag gate:\n{runs}"
    );
    let module = release_module();
    for needle in [
        "format!(\"## [{}] - \", tag.strip_prefix('v').unwrap_or(tag))",
        "Step::CheckTag => check_tag(&root)?,",
        "client_version_for(root, &tag)?;",
        "clients/typescript/package.json",
    ] {
        assert!(
            module.contains(needle),
            "{RELEASE_MODULE}: the tag gate must hold `{needle}`"
        );
    }
    for name in ["sign", "sign-client"] {
        let needs = job_needs(&doc, RELEASE_WORKFLOW, name);
        for gate in ["validate", "tests"] {
            assert!(needs.contains(&gate), "{name} must need {gate}: {needs:?}");
        }
    }
    let release_runs = job_steps(&doc, RELEASE_WORKFLOW, "release")
        .iter()
        .filter_map(|s| text(s, "run"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !release_runs.contains("CHANGELOG.md"),
        "the CHANGELOG gate must not wait until after signing"
    );
}

/// The release runs the suites through `ci.yml` (issue #3185). A plain
/// `cargo test --workspace` runs the database tests in one process, and it
/// failed on each tag from 0.9.0 to 0.12.0.
#[test]
fn release_runs_the_ci_suites_before_signing() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let tests = job(&doc, RELEASE_WORKFLOW, "tests");
    assert_eq!(text(tests, "uses"), Some("./.github/workflows/ci.yml"));
    assert_eq!(
        text(tests, "if"),
        Some("github.event_name != 'pull_request'"),
        "a tag push must run the suites"
    );
    assert!(
        !job_runs(&doc, RELEASE_WORKFLOW, "validate").contains("cargo test --workspace"),
        "the database tests cannot share one process"
    );
    let sign_if = text(job(&doc, RELEASE_WORKFLOW, "sign"), "if").unwrap_or_default();
    assert!(
        sign_if.contains("needs.tests.result == 'success'"),
        "`sign` has its own condition, so it must check `tests`: {sign_if}"
    );

    let ci = parse_workflow(CI_WORKFLOW);
    assert!(
        ci.get("on")
            .and_then(|on| on.get("workflow_call"))
            .is_some(),
        "{CI_WORKFLOW} must be callable"
    );
    // Group names ignore case. An equal group makes the call wait for its
    // own caller.
    let group = |doc: &Value| {
        doc.get("concurrency")
            .and_then(|c| text(c, "group"))
            .unwrap_or_default()
            .replace("${{ github.workflow }}", "Release")
            .to_lowercase()
    };
    assert!(group(&ci).starts_with("ci-"), "{}", group(&ci));
    assert!(group(&doc).starts_with("release-"), "{}", group(&doc));
}

// ── Release: worker container image (issue #1989) ───────────────────────────

const IMAGE_CONTRACT_AUDIT: &str = "cargo xtask audit worker-image-contract";
const CHART: &str = "charts/autumn-harvest-worker";

/// The image build runs third-party `build.rs` code. It must hold no token
/// that can push, sign or attest. A pull request that changes the
/// `Dockerfile`, `.dockerignore` or a dependency runs it as a dry run.
#[test]
fn release_builds_the_image_without_a_write_token() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let image = job(&doc, RELEASE_WORKFLOW, "image");
    // A scalar such as `write-all` would make each key lookup below `None`.
    let grants = image
        .get("permissions")
        .and_then(Value::as_mapping)
        .expect("image must set a `permissions` mapping");
    for (key, value) in grants {
        assert_eq!(
            value.as_str(),
            Some("read"),
            "image: `{key:?}` must be read-only"
        );
    }
    let runs = job_runs(&doc, RELEASE_WORKFLOW, "image");
    for step in ["build", "smoke", "worker", "save"] {
        let needle = format!("cargo xtask ci release image {step}");
        assert!(runs.contains(&needle), "image must run `{needle}`:\n{runs}");
    }
    let module = release_module();
    for needle in [
        ".args([\"build\", \"--pull\", \"--no-cache\", \"--build-arg\"])",
        ".args([\"save\", \"--output\", \"dist/worker-image.tar\", &local])",
        "\"harvest\", \"--version\"",
        "\"harvest-replay\", \"--help\"",
        "pub const IMAGE_USER: &str = \"65532:65532\";",
        "migrate_args(&url, local, &[\"run\"])",
        "migrate_args(&url, local, &[\"status\", \"--check\"])",
        "/api/harvest/health/ready",
        ".args([\"stop\", \"--timeout\", \"60\", \"worker\"])",
    ] {
        assert!(
            module.contains(needle),
            "{RELEASE_MODULE}: the image steps must hold `{needle}`"
        );
    }
    let paths: Vec<&str> = doc
        .get("on")
        .and_then(|on| on.get("pull_request"))
        .and_then(|pr| pr.get("paths"))
        .and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    for path in ["Dockerfile", ".dockerignore", "Cargo.lock", "**/Cargo.toml"] {
        assert!(
            paths.contains(&path),
            "a change to {path} must run the dry run: {paths:?}"
        );
    }
}

/// Only a tag push publishes the image. The push job runs no repository
/// code. It signs the pushed digest, not a tag, because a tag can move.
#[test]
fn release_publishes_and_signs_the_image_by_digest() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let publish = job(&doc, RELEASE_WORKFLOW, "publish-image");
    let cond = text(publish, "if").unwrap_or_default();
    assert!(
        cond.contains("github.event_name == 'push'") && cond.contains("refs/tags/"),
        "publish-image must run on a tag push only: {cond:?}"
    );
    let needs = job_needs(&doc, RELEASE_WORKFLOW, "publish-image");
    for need in ["validate", "image"] {
        assert!(
            needs.contains(&need),
            "publish-image must need `{need}`: {needs:?}"
        );
    }
    for key in ["packages", "id-token", "attestations"] {
        assert_eq!(
            permission(publish, key),
            Some("write"),
            "publish-image: `{key}`"
        );
    }
    assert_ne!(permission(publish, "contents"), Some("write"));
    let steps = job_steps(&doc, RELEASE_WORKFLOW, "publish-image");
    assert!(
        !steps.iter().any(|s| uses(s, "actions/checkout")),
        "publish-image must run no repository code"
    );
    assert!(steps.iter().any(|s| uses(s, "sigstore/cosign-installer")));
    let provenance = steps
        .iter()
        .find(|s| uses(s, "actions/attest-build-provenance"))
        .expect("publish-image must attest build provenance");
    let with = provenance.get("with").expect("attest inputs");
    assert_eq!(
        with.get("push-to-registry").and_then(Value::as_bool),
        Some(true),
        "the attestation must go to the registry next to the image"
    );
    assert!(text(with, "subject-digest").is_some(), "attest the digest");
    let runs = job_runs(&doc, RELEASE_WORKFLOW, "publish-image");
    for needle in [
        "docker load",
        "docker push",
        "cosign sign --yes \"${IMAGE}@${DIGEST}\"",
        "cosign verify",
        "--certificate-identity",
        "--certificate-oidc-issuer https://token.actions.githubusercontent.com",
    ] {
        assert!(
            runs.contains(needle),
            "publish-image must run `{needle}`:\n{runs}"
        );
    }
}

/// The GitHub Release waits for the image. A release then never names an
/// image that failed to publish.
#[test]
fn release_waits_for_the_image() {
    let doc = parse_workflow(RELEASE_WORKFLOW);
    let needs = job_needs(&doc, RELEASE_WORKFLOW, "release");
    assert!(
        needs.contains(&"publish-image"),
        "release must need `publish-image`: {needs:?}"
    );
}

/// The chart gate runs on every pull request. `helm lint` and the image
/// contract audit must run in the `lint` job.
///
/// The job runs `cargo xtask ci worker-chart`. That command runs
/// `helm lint --strict` on the chart, then the audit and its self-test.
#[test]
fn lint_job_runs_helm_lint_and_the_image_contract() {
    let doc = parse_workflow(CI_WORKFLOW);
    let runs = job_runs(&doc, CI_WORKFLOW, "lint");
    assert!(
        runs.lines()
            .map(str::trim)
            .any(|l| l == "cargo xtask ci worker-chart"),
        "the lint job must run `cargo xtask ci worker-chart`"
    );
    let tools = std::fs::read_to_string(repo_root().join("xtask/src/ci/tools.rs"))
        .expect("xtask/src/ci/tools.rs must exist");
    for needle in [
        "[\"lint\", \"--strict\", WORKER_CHART,",
        "[\"audit\", \"worker-image-contract\", \"--self-test\"]",
        "[\"audit\", \"worker-image-contract\"]",
    ] {
        assert!(
            tools.contains(needle),
            "`cargo xtask ci worker-chart` must run {needle}"
        );
    }
    assert!(
        tools.contains(&format!("\"{CHART}\"")),
        "`cargo xtask ci worker-chart` must lint {CHART}"
    );
}

/// The image contract decides each fixture as expected. The full audit needs
/// `helm`, which the `lint` job installs, so this test runs the fixtures only.
#[test]
fn image_contract_audit_passes_its_fixtures() {
    let output = crate::xtask_bin::xtask()
        .args(["audit", "worker-image-contract", "--self-test"])
        .output()
        .expect("run cargo xtask audit worker-image-contract --self-test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains(" cases, 0 failed"),
        "`{IMAGE_CONTRACT_AUDIT} --self-test` failed:\n{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The Dockerfile pins each base image by digest. Dependabot keeps the
/// digests current.
#[test]
fn dependabot_watches_the_image_base() {
    let doc = parse_workflow(DEPENDABOT);
    let docker = doc
        .get("updates")
        .and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .find(|u| text(u, "package-ecosystem") == Some("docker"))
        .unwrap_or_else(|| panic!("{DEPENDABOT} must watch the `docker` ecosystem"));
    assert_eq!(text(docker, "directory"), Some("/"));
}
