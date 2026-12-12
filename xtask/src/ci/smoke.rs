//! `cargo xtask ci smoke`: boot an app as a user does and drive it over
//! HTTP until a workflow completes.
//!
//! - `quickstart` runs the exact README quickstart command, the documented
//!   `harvest preflight` call, and the `greeting` workflow.
//! - `scaffold` runs the app that `harvest new` made, and its workflow.
//! - `openapi-client` compares the served `OpenAPI` document with
//!   `docs/openapi.json`, then generates and drives the TypeScript client.
//!
//! The step sets `AUTUMN_PROFILE` and `AUTUMN_MANIFEST_DIR`. Each app
//! listens on port 3000.

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::thread::sleep;
use std::time::Duration;

use smop::prelude::*;

use crate::util::repo_root;

/// The harvest API of the app under test.
pub const BASE: &str = "http://localhost:3000/api/harvest";

/// Each smoke run of `cargo xtask ci smoke`.
#[derive(Debug, Subcommand)]
pub enum Smoke {
    /// Run `cargo run -p quickstart`, the documented preflight and the
    /// `greeting` workflow until it completes.
    Quickstart,
    /// Run a scaffolded app and its workflow until it completes.
    Scaffold {
        /// The directory that `harvest new` made.
        #[arg(long)]
        dir: PathBuf,
        /// The app name that `harvest new` took.
        #[arg(long)]
        name: String,
    },
    /// Check the served `OpenAPI` document and drive the generated
    /// TypeScript client against the quickstart.
    OpenapiClient,
}

/// Runs one smoke.
pub fn run(smoke: Smoke) -> Result<ExitCode> {
    match smoke {
        Smoke::Quickstart => quickstart(),
        Smoke::Scaffold { dir, name } => scaffold(&dir, &name),
        Smoke::OpenapiClient => openapi_client(),
    }
}

/// Fails the step with a GitHub error annotation.
fn fail(message: &str) -> smop::anyhow::Error {
    println!("::error::{message}");
    anyhow!("{message}")
}

/// The app under test. Dropping it kills the process.
struct App {
    child: sh::ChildProcess,
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

impl App {
    /// Starts `command` and waits up to 60 seconds for the health route.
    /// An app that exits first fails at once.
    fn start(command: sh::CommandBuilder, what: &str) -> Result<Self> {
        let mut app = Self {
            child: command.echo().spawn()?,
        };
        for second in 1..=60 {
            if get(&format!("{BASE}/health")).is_ok_and(|r| r.status() < 400) {
                println!("app healthy after {second}s");
                return Ok(app);
            }
            if app.child.try_wait()?.is_some() {
                return Err(fail(&format!("{what} exited before becoming healthy")));
            }
            sleep(Duration::from_secs(1));
        }
        Err(fail(&format!("{what} never became healthy")))
    }
}

fn get(url: &str) -> Result<http::Response> {
    http::request("GET", url).send()
}

/// Starts `workflow` with the README input and returns its execution id.
fn start_workflow(workflow: &str) -> Result<String> {
    let response = http::request("POST", &format!("{BASE}/workflows/{workflow}/start"))
        .header("Content-Type", "application/json")
        .body(r#"{"workflow_id":"ci-1","input":"World"}"#)
        .send()
        .and_then(http::Response::error_for_status)
        .map_err(|err| fail(&format!("start request failed: {err:#}")))?;
    let text = response.text()?;
    println!("start response: {text}");
    execution_id(text).ok_or_else(|| fail("no execution_id in start response"))
}

/// Reads `execution_id` from a start response.
pub fn execution_id(response: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(response).ok()?;
    value
        .get("execution_id")?
        .as_str()
        .filter(|id| !id.is_empty())
        .map(ToOwned::to_owned)
}

/// Reads `execution.state` from a describe response.
pub fn execution_state(response: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(response).ok()?;
    value
        .get("execution")?
        .get("state")?
        .as_str()
        .map(ToOwned::to_owned)
}

/// The terminal states that are not `COMPLETED`.
const FAILED_STATES: &[&str] = &["FAILED", "TIMED_OUT", "TERMINATED", "CANCELLED"];

/// Polls the execution once a second until it completes.
fn await_completed(execution: &str, seconds: u32, what: &str) -> Result<()> {
    for second in 1..=seconds {
        let state = get(&format!("{BASE}/workflows/{execution}"))
            .ok()
            .and_then(|r| r.text().ok().and_then(execution_state));
        println!("t={second}s state={}", state.as_deref().unwrap_or("<none>"));
        match state.as_deref() {
            Some("COMPLETED") => {
                println!("workflow reached COMPLETED; {what} runs end to end");
                return Ok(());
            }
            Some(state) if FAILED_STATES.contains(&state) => {
                return Err(fail(&format!(
                    "workflow reached terminal-but-not-completed state: {state}"
                )));
            }
            _ => sleep(Duration::from_secs(1)),
        }
    }
    Err(fail("workflow did not reach COMPLETED within the timeout"))
}

/// The cargo error of an ambiguous `cargo run -p autumn-harvest-cli`.
const AMBIGUOUS_BIN: &str = "could not determine which binary to run";

/// Checks the README quickstart end to end.
///
/// It catches two regressions:
///
/// - Issue #1319. The bare `cargo run -p autumn-harvest-cli -- ...` form of
///   the docs must resolve to a binary. Without `default-run`, cargo exits
///   101 before the CLI parses an argument.
/// - Issue #1284. The admin route behind preflight must answer an
///   unauthenticated caller in the dev profile. The session layer of a real
///   autumn-web app inserts an empty `Session` first, the shape that let the
///   bug survive a plausible fix. A 401 is now a regression.
fn quickstart() -> Result<ExitCode> {
    let _app = App::start(
        sh::cargo()
            .args(["run", "-p", "quickstart"])
            .dir(repo_root()),
        "quickstart app",
    )?;

    let code = get(&format!("{BASE}/admin/preflight"))?.status();
    println!("GET /admin/preflight -> {code}");
    if code == 401 || code == 403 {
        return Err(fail(&format!(
            "regression of issue #1284: the documented dev-profile preflight call is gated ({code}); AUTUMN_PROFILE=dev must serve the management API to an unauthenticated caller"
        )));
    }
    if code != 200 {
        return Err(fail(&format!("preflight returned {code}, expected 200")));
    }

    // Exit codes are deploy-gate friendly: 0 is pass, 2 is warn, 1 is a fail
    // or a transport error. A single-worker CI app can warn.
    let preflight = sh::cargo()
        .args([
            "run",
            "-p",
            "autumn-harvest-cli",
            "--",
            "--base-url",
            BASE,
            "preflight",
        ])
        .dir(repo_root())
        .stderr_to_stdout()
        .capture()?;
    println!("{}", preflight.stdout());
    println!("harvest preflight exit={}", preflight.code());
    if preflight.stdout().contains(AMBIGUOUS_BIN) {
        return Err(fail(
            "regression of issue #1319: cargo run -p autumn-harvest-cli -- ... is ambiguous (missing default-run)",
        ));
    }
    if !matches!(preflight.code(), 0 | 2) {
        return Err(fail(&format!(
            "harvest preflight exited {}; README step 3 must pass (0) or warn (2), never fail",
            preflight.code()
        )));
    }

    // The workflow has a 30s durable timer between its two activities, so
    // the poll needs headroom well past 30s.
    let execution = start_workflow("greeting")?;
    await_completed(&execution, 90, "quickstart")?;
    Ok(ExitCode::SUCCESS)
}

/// Runs the scaffolded app and its workflow.
fn scaffold(dir: &Path, name: &str) -> Result<ExitCode> {
    let binary = dir
        .join("target")
        .join("debug")
        .join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
    let _app = App::start(sh::cmd(&binary), "scaffolded app")?;
    let execution = start_workflow(&format!("{name}_workflow"))?;
    await_completed(&execution, 60, "scaffold")?;
    Ok(ExitCode::SUCCESS)
}

/// The served document must equal the checked-in artifact.
///
/// `openapi_spec` proves it in process. This proves it over the wire. Both
/// sides parse to JSON values, so key order does not matter.
fn openapi_client() -> Result<ExitCode> {
    let _app = App::start(
        sh::cargo()
            .args(["run", "-p", "quickstart"])
            .dir(repo_root()),
        "quickstart app",
    )?;
    let served: serde_json::Value = serde_json::from_str(
        get(&format!("{BASE}/openapi.json"))?
            .error_for_status()?
            .text()?,
    )?;
    let artifact: serde_json::Value =
        serde_json::from_str(&crate::util::read_repo_file("docs/openapi.json")?)?;
    if served != artifact {
        return Err(fail(
            "the served `OpenAPI` document differs from docs/openapi.json",
        ));
    }

    let client = repo_root().join("examples").join("typescript-client");
    let npm = |args: &[&str]| sh::cmd(npm_program()).args(args).dir(&client).echo();
    // The registry is the one thing here that fails for unrelated reasons.
    // Two tries, then it is real.
    if !npm(&["ci", "--no-audit", "--no-fund"]).success()? {
        sleep(Duration::from_secs(10));
        npm(&["ci", "--no-audit", "--no-fund"]).run()?;
    }
    npm(&["run", "generate"]).run()?;
    npm(&["run", "typecheck"]).run()?;
    npm(&["start"]).run()?;
    Ok(ExitCode::SUCCESS)
}

/// `npm` is a `.cmd` shim on Windows.
const fn npm_program() -> &'static str {
    if cfg!(windows) { "npm.cmd" } else { "npm" }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_execution_id_is_read_from_a_start_response() {
        assert_eq!(
            execution_id(r#"{"execution_id":"e-1","run_id":"r"}"#).as_deref(),
            Some("e-1")
        );
        assert_eq!(execution_id(r#"{"execution_id":""}"#), None);
        assert_eq!(execution_id("not json"), None);
    }

    #[test]
    fn the_state_is_read_from_a_describe_response() {
        assert_eq!(
            execution_state(r#"{"execution":{"state":"RUNNING"}}"#).as_deref(),
            Some("RUNNING")
        );
        assert_eq!(execution_state(r#"{"execution":{}}"#), None);
    }

    #[test]
    fn each_failed_state_is_terminal_and_completed_is_not_failed() {
        assert!(!FAILED_STATES.contains(&"COMPLETED"));
        assert_eq!(FAILED_STATES.len(), 4);
    }
}
