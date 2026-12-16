//! `cargo xtask perf mesh-spend-window`: the Ledger harness of the mesh
//! spend read, `llm_ledger::spend_for_mesh` (issue #2841).
//! `docs/performance-mesh-spend-window.md` documents it.
//!
//! The capture test
//! `mesh_spend_window_perf::zz_capture_mesh_spend_window_evidence` seeds the
//! fixture of the issue at 7, 30 and 90 days of history, each in a fresh
//! database. It reads the spend with the migrated schema, then drops the mesh
//! index and its statistics and reads it with the older
//! `spend_for_search_attrs`. So it reproduces the baseline on every checkout.
//! It also measures the WAL of 10,000 agent runs with and without the index.
//!
//! Usage, with or without `HARVEST_TEST_DATABASE_URL`:
//!
//! ```text
//! HARVEST_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo xtask perf mesh-spend-window
//! ```
//!
//! `HARVEST_TEST_DATABASE_URL` is an admin URL. Without it, the harness
//! falls back to a testcontainer. The server needs `pg_stat_statements` in
//! `shared_preload_libraries`.
//!
//! It writes into `docs/perf-artifacts/mesh-spend-window/`.

use std::process::ExitCode;

use smop::prelude::*;

use super::support::{self, Capture, Ctx, Verdict};

/// The capture test that this command runs once.
const CAPTURE: Capture = Capture {
    filter: "mesh_spend_window_perf::zz_capture_mesh_spend_window_evidence",
    log: "/tmp/mesh_spend_window_capture.log",
    out_dir: "docs/perf-artifacts/mesh-spend-window",
    before_after: true,
    marker: "^equivalence confirmed:",
    verdict: Verdict::Equivalence,
};

/// Arguments of `cargo xtask perf mesh-spend-window`.
#[derive(Debug, Args)]
pub struct Args {}

/// Runs `cargo xtask perf mesh-spend-window`.
pub fn run(_args: Args) -> Result<ExitCode> {
    support::run_capture(&Ctx::from_env(), &CAPTURE)
}
