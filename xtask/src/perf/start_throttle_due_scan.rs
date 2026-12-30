//! `cargo xtask perf start-throttle-due-scan`: the Ledger harness of the
//! due read in `throttle::fire_due_on_conn` (issue #2835).
//! `docs/performance-start-throttle-due-scan.md` documents it.
//!
//! The capture test
//! `throttle_due_scan_perf::zz_capture_throttle_due_scan_evidence` seeds ten
//! backlogs of up to 100,000 deferred starts. On each one it runs the read
//! from before the issue and the current read. It checks that both pick the
//! same rows, and it records the plan of each.
//!
//! Usage:
//!
//! ```text
//! HARVEST_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo xtask perf start-throttle-due-scan
//! ```
//!
//! `HARVEST_TEST_DATABASE_URL` is an admin URL of a superuser. The capture
//! creates one migrated database for each backlog.
//!
//! It writes into `docs/perf-artifacts/start-throttle-due-scan/`.

use std::process::ExitCode;

use smop::prelude::*;

use super::support::{self, Capture, Ctx, Verdict};

/// The capture test that this command runs once.
const CAPTURE: Capture = Capture {
    filter: "throttle_due_scan_perf::zz_capture_throttle_due_scan_evidence",
    log: "/tmp/start_throttle_due_scan_capture.log",
    out_dir: "docs/perf-artifacts/start-throttle-due-scan",
    before_after: true,
    marker: "^equivalence confirmed:",
    verdict: Verdict::Equivalence,
};

/// Arguments of `cargo xtask perf start-throttle-due-scan`.
#[derive(Debug, Args)]
pub struct Args {}

/// Runs `cargo xtask perf start-throttle-due-scan`.
pub fn run(_args: Args) -> Result<ExitCode> {
    support::run_capture(&Ctx::from_env(), &CAPTURE)
}
