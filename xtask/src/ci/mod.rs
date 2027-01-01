//! CI drivers (formerly `.github/ci/*`).

use std::process::ExitCode;

use smop::prelude::*;

pub mod advisory_scan;
pub mod changes;
pub mod chaos_watchdog;
pub mod coverage;
pub mod demo;
pub mod dst_seeds;
pub mod fuzz;
pub mod gates;
pub mod pull_test_images;
pub mod release;
pub mod release_pr;
pub mod run_suites;
pub mod runner;
pub mod smoke;
pub mod test_mutants;
pub mod tools;

/// Each subcommand of `cargo xtask ci`.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Port of `.github/ci/advisory-scan.sh`.
    AdvisoryScan(advisory_scan::Args),
    /// Port of `.github/ci/chaos-watchdog.sh`.
    ChaosWatchdog(chaos_watchdog::Args),
    /// Port of `.github/ci/coverage.py`.
    Coverage(coverage::Args),
    /// Port of `.github/ci/pull-test-images.sh`.
    PullTestImages(pull_test_images::Args),
    /// Port of `.github/ci/run-suites.sh`.
    RunSuites(run_suites::Args),
    /// Decide whether the change is docs-only and write the step outputs
    /// `base_sha`, `code` and `chapter`.
    Changes(changes::Args),
    /// Prepare a hosted runner: free disk, user namespaces, apt packages.
    /// Each step refuses to run outside CI.
    #[command(subcommand)]
    Runner(runner::Step),
    /// Check and test the alert rules with the pinned `promtool`.
    Promtool,
    /// Lint the worker chart with the pinned `helm`, then run the worker
    /// image contract audit with it.
    WorkerChart,
    /// Validate the `OpenAPI` documents with the pinned validator.
    OpenapiValidate,
    /// Boot an app and drive a workflow to `COMPLETED` over HTTP.
    #[command(subcommand)]
    Smoke(smoke::Smoke),
    /// Run an example offline and check its output.
    #[command(subcommand)]
    Demo(demo::Demo),
    /// Run the comment hygiene self-test, then the gate against the base of
    /// this push or pull request.
    CommentHygiene,
    /// Run the parity gaps self-test, then the gate against the base of this
    /// push or pull request.
    ParityGaps,
    /// Gate workflow payload schema changes (issue #794).
    SchemaGate,
    /// Fail when a job in `RESULTS` neither passed nor skipped.
    JobsPassed,
    /// Run a `cargo test` command and fail when it ran no test.
    ExpectTests(gates::ExpectTestsArgs),
    /// Check the seed inputs of a nightly DST job and write its seed plan
    /// to `GITHUB_ENV`.
    #[command(subcommand)]
    DstSeeds(dst_seeds::Plan),
    /// Build, restore, fuzz or minimize one target of `fuzz-nightly.yml`.
    #[command(subcommand)]
    Fuzz(fuzz::Step),
    /// Run one unprivileged step of `release.yml`: check the tag, resolve
    /// the version, build, pack, write an SBOM, or build and test the image.
    #[command(subcommand)]
    Release(release::Step),
    /// Run one check of `release-pr.yml`: the merge equals the head, the
    /// comment hygiene ratchet, or the schema acknowledgement.
    #[command(subcommand)]
    ReleasePr(release_pr::Step),
    /// Run mutants against the changed database tests of a pull request:
    /// plan the jobs, run one shard, or judge the outcomes.
    #[command(subcommand)]
    TestMutants(test_mutants::Step),
}

/// Runs one subcommand of `cargo xtask ci`.
pub fn run(command: Command) -> Result<ExitCode> {
    match command {
        Command::AdvisoryScan(args) => advisory_scan::run(args),
        Command::ChaosWatchdog(args) => chaos_watchdog::run(args),
        Command::Coverage(args) => coverage::run(args),
        Command::PullTestImages(args) => pull_test_images::run(args),
        Command::RunSuites(args) => run_suites::run(args),
        Command::Changes(args) => changes::run(&args),
        Command::Runner(step) => runner::run(step),
        Command::Promtool => tools::promtool(),
        Command::WorkerChart => tools::worker_chart(),
        Command::OpenapiValidate => tools::openapi_validate(),
        Command::Smoke(smoke) => smoke::run(smoke),
        Command::Demo(demo) => demo::run(demo),
        Command::CommentHygiene => gates::comment_hygiene(),
        Command::ParityGaps => gates::parity_gaps(),
        Command::SchemaGate => gates::schema_gate(),
        Command::JobsPassed => gates::jobs_passed(),
        Command::ExpectTests(args) => gates::expect_tests(&args),
        Command::DstSeeds(plan) => dst_seeds::run(plan),
        Command::Fuzz(step) => fuzz::run(step),
        Command::Release(step) => release::run(step),
        Command::ReleasePr(step) => release_pr::run(step),
        Command::TestMutants(step) => test_mutants::run(step),
    }
}
