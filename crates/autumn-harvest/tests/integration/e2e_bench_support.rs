//! Shared harness for the end-to-end benchmark suite (issue #941).
//!
//! Harvest publishes two other performance artifacts. The replay CPU budget
//! (#135) holds a 10 000-event history under 200 ms. The task-claim
//! microbenchmark (#786) has a p50 CI gate. Neither answers the first
//! question an evaluating architect asks — *how many workflows per second, end
//! to end, and at what latency?* This harness produces that answer, and
//! `docs/benchmarks.md` publishes it.
//!
//! # Consumers
//!
//! * `benches/e2e_bench.rs` — the full 4-scenario x 3-shard-count matrix. The
//!   one command `cargo xtask bench run` runs.
//! * `benches/replay_bench.rs` — reuses [`build_history`] and
//!   [`sequential_workflow`] so the replay scenario published here and the #135
//!   budget bench can never measure different histories.
//! * `tests/integration/benchmarks_docs.rs` — the docs-drift guard.
//!
//! # What this harness is not
//!
//! It is **not a CI gate**. Issue #941 puts CI-gated end-to-end regression
//! budgets explicitly out of scope; no manifest row runs any scenario here.
//! `benchmarks_docs.rs` asserts that.
//!
//! It also deliberately contains **no claim or enqueue scenario**: those are
//! #786's, together with the only performance gate CI runs.
//!
//! # Measurement contract
//!
//! * **Warmup.** Every database scenario drains a discarded warmup batch before
//!   the measured window opens ([`warmup_batch_for`]). The dispatch scenario
//!   also discards the leading tenth of its samples ([`measured_samples`]).
//!   The signal scenario instead signals a separate warmup cohort through the
//!   identical path and keeps none of it. There, no warmup sample reaches the
//!   published percentiles by construction, not by trimming.
//! * **Soundness before headlines.** A scenario with too few samples, an
//!   incomplete drain or an idle shard reports `n/a` and a named reason
//!   ([`latency_soundness`], [`throughput_soundness`]).
//! * **Load is bounded, per scenario, on purpose.** `throughput` runs a
//!   *bounded closed loop*. A fixed population stays in flight and is topped
//!   up as runs complete. So queue depth stays shallow, and the rate is
//!   sustained, not a slice of a draining backlog. A pre-loaded backlog
//!   measures the claim-depth curve, which is the finding of issue #786. §5 of
//!   `docs/plans/2026-09-01-e2e-benchmark-suite.md` has the measurement that
//!   forced the change. [`inflight_soundness`] refuses to publish a run in
//!   which the harness, not the engine, was the limiter.
//!   `dispatch_latency` and `signal_roundtrip` are paced *below* saturation.
//!   [`pacing_verdict`] marks a run that could not hold its pace. So a
//!   queueing measurement is never published as a dispatch measurement.
//! * **Clocks.** The signal round-trip is measured end to end on one monotonic
//!   `Instant` clock inside a single process. Activity dispatch spans a DB
//!   clock (`harvest_task_queue.created_at`) and the host clock. So the
//!   harness *measures* the host-to-database offset and publishes it as an
//!   error term.

#![allow(dead_code)]

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use autumn_harvest::context::WorkflowContext;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use jiff::Timestamp;
use serde_json::Value;

// ---------------------------------------------------------------------------
// Pure section — no database, no `db` feature. Unit-tested below and reachable
// from every build (including `--no-default-features`), which is also what lets
// `replay_bench.rs` pull the history builder out of it.
// ---------------------------------------------------------------------------

/// The four published scenarios (issue #941 AC1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BenchScenario {
    /// Sustained workflows completed per second for the canonical 3-activity
    /// workflow, measured under a bounded closed loop.
    Throughput,
    /// Activity dispatch latency (schedule -> handler start), p50/p99, measured
    /// under a deliberately unsaturated paced load.
    DispatchLatency,
    /// Signal round-trip latency (HTTP request sent -> workflow observes the
    /// signal), p50/p99, also paced.
    SignalRoundtrip,
    /// Replay throughput over the #135 history. Shard-invariant by
    /// construction, so it doubles as the run's noise control.
    ReplayThroughput,
    /// The highest offered start rate a shard sustains, under an open loop.
    ///
    /// Opt-in. It is not part of the published matrix, see
    /// [`BenchScenario::capacity`].
    Capacity(CapacityArm),
}

/// The workflow shape of one capacity arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapacityArm {
    /// A workflow with zero activities.
    Noop,
    /// The canonical 3-activity workflow.
    Canonical,
}

/// Filter alias that selects every capacity arm.
pub const CAPACITY_FILTER_ALIAS: &str = "capacity";

/// Shard counts every scenario is run at (issue #941 AC2).
pub const SHARD_COUNTS: [u32; 3] = [1, 2, 4];

/// The release whose numbers [`PUBLISHED_BASELINES`] holds, and therefore the
/// `docs/benchmarks/results-v<version>.md` the docs guard checks.
///
/// Deliberately **not** `CARGO_PKG_VERSION`. Issue #941 AC4 asks that each
/// release's numbers be *kept*, not that every release have fresh ones.
/// A benchmark sweep is a 20-40 minute run on a reference box. Tying the guard
/// to the crate version would fail CI on every bump until somebody re-measured.
/// Bump this constant in the commit that adds a new results file and updates
/// the baselines below. See "Publishing a new release's numbers" in
/// `docs/benchmarks.md`.
pub const PUBLISHED_RESULTS_VERSION: &str = "0.8.0";

/// Published reproduction tolerance (issue #941 AC3): a fresh clone on the
/// documented hardware should land within this percentage of the published
/// number.
pub const REPRO_TOLERANCE_PCT: f64 = 15.0;

/// Fewest post-warmup latency samples a published percentile may rest on.
pub const MIN_LATENCY_SAMPLES: usize = 200;

/// Fewest observed completions a published throughput figure may rest on.
pub const MIN_THROUGHPUT_COMPLETIONS: usize = 200;

/// Fraction of a measured batch run first and discarded, as a divisor
/// (`measured / 5` = 20%).
pub const WARMUP_DIVISOR: usize = 5;

/// Fraction of collected latency samples discarded as warmup, as a divisor
/// (`len / 10` = the leading 10%).
pub const SAMPLE_WARMUP_DIVISOR: usize = 10;

/// A paced scenario must achieve at least this fraction of its target start
/// rate; below it the run is reporting queueing, not dispatch.
pub const PACING_HOLD_RATIO: f64 = 0.90;

/// The closed-loop throughput scenario must hold at least this fraction of its
/// in-flight target on average. Below it, the harness is the limiter.
pub const INFLIGHT_HOLD_RATIO: f64 = 0.90;

/// Activities in the replay history. `2n + 1` events, so 5 000 activities is
/// the 10 001-event history issue #135 budgets at 200 ms.
pub const REPLAY_ACTIVITY_COUNT: usize = 5_000;

/// Events in the replay history built by [`build_history`] at
/// [`REPLAY_ACTIVITY_COUNT`].
pub const REPLAY_EVENT_COUNT: usize = 2 * REPLAY_ACTIVITY_COUNT + 1;

/// Workflow type name used by every database scenario.
pub const BENCH_WORKFLOW: &str = "harvest_e2e_bench_wf";

/// The zero-activity workflow of the `capacity_noop` arm.
pub const BENCH_NOOP_WORKFLOW: &str = "harvest_e2e_bench_noop_wf";

/// The workflow the signal scenario parks on `wait_for_signal`.
pub const BENCH_SIGNAL_WORKFLOW: &str = "harvest_e2e_bench_signal_wf";

/// Signal name the round-trip scenario delivers.
pub const BENCH_SIGNAL: &str = "bench_signal";

/// The three activities of the canonical workflow (issue #941, AC1 clause (a)).
pub const BENCH_ACTIVITIES: [&str; 3] = [
    "harvest_e2e_bench_step_1",
    "harvest_e2e_bench_step_2",
    "harvest_e2e_bench_step_3",
];

/// Prefix of every shard database this harness creates against an admin URL.
///
/// See [`sweep_step`], which owns the rest of the name shape.
pub const E2E_DB_PREFIX: &str = "harvest_e2e_";

/// What the stale-database sweep should do with one candidate (issue #1288).
///
/// A shard database is named `{E2E_DB_PREFIX}{token}_{seq}_s{shard}`:
///
/// * `token` — 16 lowercase hex digits, from the claim harness's `db::run_token`.
///   The e2e harness shares that token function with the claim harness. A
///   single process therefore mints one token for the life of its run,
///   regardless of which harness asks.
/// * `seq` — decimal digits in `u64` range, from an `AtomicU64` counter.
/// * `shard` — decimal digits in `u32` range. `ShardId::as_i32` is signed.
///   Every shard this harness ever mints is `idx as i32` for `idx in
///   0..shard_count`. It is therefore never negative. Checking `u32` here,
///   rather than `i32`, is what keeps a decoy such as `..._s-1` from
///   round-tripping as canonical and being handed to the sweep.
///
/// Same asymmetry as the claim harness's own `sweep_step`. This mirrors that
/// check for a different name shape rather than extending it. Refusing to
/// reclaim one of ours leaks a database. Reclaiming one of theirs destroys
/// data. Every ambiguous case resolves to `SweepStep::Skip`.
#[must_use]
pub fn sweep_step(datname: &str) -> super::claim_bench_support::SweepStep {
    use super::claim_bench_support::{SweepStep, is_canonical_decimal, is_run_token};

    let Some(rest) = datname.strip_prefix(E2E_DB_PREFIX) else {
        return SweepStep::Skip;
    };
    // Exactly three components. The trailing `None` rejects a longer name.
    let mut parts = rest.split('_');
    let (Some(token), Some(seq), Some(shard), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return SweepStep::Skip;
    };
    if !is_run_token(token) || !is_canonical_decimal::<u64>(seq) {
        return SweepStep::Skip;
    }
    let Some(shard_digits) = shard.strip_prefix('s') else {
        return SweepStep::Skip;
    };
    if !is_canonical_decimal::<u32>(shard_digits) {
        return SweepStep::Skip;
    }
    SweepStep::AskServer
}

/// Task dispatches per completed `bench_workflow` run.
///
/// A dispatch is a claim: a worker picks up a `harvest_task_queue` row and
/// runs it. With [`EAGER_ENV_VAR`] on, an activity can also start with its
/// decision and no claim. The count of dispatches stays the same. The workflow task keeps one row for the whole execution, reused
/// through park and wake updates. The engine still claims that one row
/// several times. It claims the row once to start the run, then once more
/// each time an activity completes and wakes it. Three sequential activities
/// give four workflow-task claims: the start, plus one resume per activity.
/// Each activity also gets claimed once, as its own row. The total is
/// `2 * BENCH_ACTIVITIES.len() + 1`: four workflow-task dispatches plus one
/// activity-task dispatch per entry in [`BENCH_ACTIVITIES`].
///
/// `docs/benchmarks.md` publishes this multiplier next to the headline table
/// (issue #1309). A reader can use it to convert a workflows/sec cell into a
/// rough per-dispatched-task rate, comparable to another engine's own units.
/// The constant derives from the workflow's real shape, so the published
/// number cannot drift from it.
pub const DISPATCHES_PER_WORKFLOW: usize = 2 * BENCH_ACTIVITIES.len() + 1;

/// Path prefix the plugin's harvest API router is nested under.
pub const SIGNAL_ROUTE_PREFIX: &str = "/api/harvest/workflows";

/// Environment variable carrying one Postgres URL per shard, comma-separated.
/// This is the path `cargo xtask bench run` uses against the committed compose
/// topology.
pub const SHARD_URLS_ENV_VAR: &str = "HARVEST_BENCH_SHARD_URLS";

/// Opt-in reproduction check: compare this run against the published baselines
/// at [`REPRO_TOLERANCE_PCT`] and print a per-number verdict.
pub const CHECK_ENV_VAR: &str = "HARVEST_BENCH_CHECK";

/// Comma-separated scenario ids to run. Unset runs all four.
///
/// A reader reproducing one published headline should not have to sit through
/// the whole 4x3 matrix to do it.
pub const SCENARIO_FILTER_ENV_VAR: &str = "HARVEST_BENCH_SCENARIOS";

/// Override the closed-loop in-flight population per shard.
///
/// The load level *is* the experiment for a closed-loop throughput measurement
/// (throughput = concurrency / latency). So it is a documented knob, not a
/// buried constant. A reader can re-run at their own load level and see where
/// their deployment saturates. The published numbers are taken at the default.
pub const INFLIGHT_ENV_VAR: &str = "HARVEST_BENCH_INFLIGHT";

/// Override the number of measured completions per shard.
pub const WORKFLOWS_ENV_VAR: &str = "HARVEST_BENCH_WORKFLOWS";

/// Override the claim loops of each worker (issue #2007).
///
/// Unset keeps the worker default. The resident hit-rate record compares one
/// claim loop against the default with this knob.
pub const CLAIM_LOOPS_ENV_VAR: &str = "HARVEST_BENCH_CLAIM_LOOPS";

/// The claim loops that `raw` asks for, or `None` for the worker default.
///
/// A malformed or zero value means the default, as for [`positive_override`].
#[must_use]
pub fn claim_loops_override(raw: Option<&str>) -> Option<usize> {
    raw.and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|v| *v > 0)
}

/// Override the slots of each worker, as `<workflows>x<activities>`.
///
/// Unset keeps [`MAX_CONCURRENT_WORKFLOWS`] and [`MAX_CONCURRENT_ACTIVITIES`],
/// as the published numbers were taken. `20x50` gives the slots of a default
/// `WorkerConfig`. The pool stays at [`POOL_SIZE_PER_SHARD`], so a large slot
/// count can wait for a connection.
pub const WORKER_SLOTS_ENV_VAR: &str = "HARVEST_BENCH_WORKER_SLOTS";

/// The workflow slots and the activity slots that `raw` asks for.
///
/// A malformed value, or one with a zero, means the default slots.
#[must_use]
pub fn worker_slots(raw: Option<&str>) -> (usize, usize) {
    let slots = |v: &str| v.trim().parse::<usize>().ok().filter(|v| *v > 0);
    raw.and_then(|v| v.split_once('x'))
        .and_then(|(workflows, activities)| Some((slots(workflows)?, slots(activities)?)))
        .unwrap_or((MAX_CONCURRENT_WORKFLOWS, MAX_CONCURRENT_ACTIVITIES))
}

/// The most rows of one claim statement.
///
/// Unset keeps one row per claim. So do `0`, `1` and `off`. The published
/// baselines were taken with one row per claim, and the reproduction check
/// compares against them. A number above `1` sets that cap.
/// [`CLAIM_BATCH_WORKER_DEFAULT`] takes the worker default, which claims in
/// batches.
pub const CLAIM_BATCH_ENV_VAR: &str = "HARVEST_BENCH_CLAIM_BATCH";

/// The [`CLAIM_BATCH_ENV_VAR`] value that takes the worker default,
/// `WorkerConfig::default().claim_batch_max`.
pub const CLAIM_BATCH_WORKER_DEFAULT: &str = "default";

/// The batch cap that `raw` asks for, or `None` for one row per claim.
///
/// Only a number above `1` and [`CLAIM_BATCH_WORKER_DEFAULT`] give a cap.
/// Every other value keeps one row per claim, so a typo does not change the
/// arm that a run measures.
#[must_use]
pub fn claim_batch_override(raw: Option<&str>) -> Option<std::num::NonZeroU8> {
    let value = raw?.trim();
    if value.eq_ignore_ascii_case(CLAIM_BATCH_WORKER_DEFAULT) {
        return autumn_harvest::builder::WorkerConfig::default().claim_batch_max;
    }
    value
        .parse::<u8>()
        .ok()
        .filter(|rows| *rows > 1)
        .and_then(std::num::NonZeroU8::new)
}

/// The rows per claim statement that `raw` gives, for the report header.
///
/// `raw` is the [`CLAIM_BATCH_ENV_VAR`] value. A report of a batch run and a
/// report of a run with one row per claim then differ in their headers.
///
/// A claim statement takes 2, 4 or 8 rows, so the label rounds a cap down
/// to one of them, as `queue::ClaimBatch::at_most` does. This file also
/// builds with no `db` feature, so it does not name that type.
#[must_use]
pub fn rows_per_claim_label(raw: Option<&str>) -> String {
    claim_batch_override(raw).map_or_else(
        || "1".to_owned(),
        |cap| {
            let rows = match cap.get() {
                8.. => 8,
                4..=7 => 4,
                _ => 2,
            };
            format!("up to {rows}")
        },
    )
}

/// Set to `0` or `off` to turn the lean claim statement off. Unset keeps
/// the worker default, which is on.
pub const CLAIM_LEAN_ENV_VAR: &str = "HARVEST_BENCH_CLAIM_LEAN";

/// Whether the [`CLAIM_LEAN_ENV_VAR`] value leaves the lean claim on.
///
/// Only `0` and `off` turn it off. Every other value keeps the worker
/// default, so a typo does not change the arm that a run measures.
#[must_use]
pub fn claim_lean_enabled(raw: Option<&str>) -> bool {
    !raw.is_some_and(|value| {
        let value = value.trim();
        value == "0" || value.eq_ignore_ascii_case("off")
    })
}

/// Set to `1` or `on` to let a decision start its activities.
///
/// Unset keeps it off, not the worker default. The published baselines were
/// taken that way, and the reproduction check compares against them.
pub const EAGER_ENV_VAR: &str = "HARVEST_BENCH_EAGER";

/// Whether the [`EAGER_ENV_VAR`] value turns the eager activity start on.
///
/// Only `1` and `on` turn it on, so a typo does not change the arm that a
/// run measures.
#[must_use]
pub fn eager_start_enabled(raw: Option<&str>) -> bool {
    raw.is_some_and(|value| {
        let value = value.trim();
        value == "1" || value.eq_ignore_ascii_case("on")
    })
}

/// Set to `1` to run the throughput scenario in owner mode (issue #2252).
///
/// The bench turns owner mode on in each shard database before the fleet
/// starts, and waits until the workers own every partition.
pub const OWNER_MODE_ENV_VAR: &str = "HARVEST_BENCH_OWNER_MODE";

/// Whether the [`OWNER_MODE_ENV_VAR`] value turns owner mode on.
#[must_use]
pub fn owner_mode_enabled(raw: Option<&str>) -> bool {
    raw.is_some_and(|value| value.trim() == "1")
}

/// Read a positive-integer override from the environment, falling back to
/// `default`.
///
/// A malformed or zero value falls back rather than failing: a typo in a
/// benchmark knob should not look like a benchmark result.
#[must_use]
pub fn positive_override(raw: Option<&str>, default: usize) -> usize {
    raw.and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

/// Comma-separated shard counts to run. Unset runs [`SHARD_COUNTS`].
pub const SHARD_FILTER_ENV_VAR: &str = "HARVEST_BENCH_SHARDS";

/// A directory for per-shard stats snapshots (issue #1956).
///
/// When set, teardown writes `pg_stat_statements` and `pg_stat_user_tables`
/// of each shard database here, before it drops the database. Unset writes
/// nothing.
pub const STATS_DIR_ENV_VAR: &str = "HARVEST_BENCH_STATS_DIR";

/// The stats directory from the raw value of [`STATS_DIR_ENV_VAR`]. A blank
/// value means no snapshot.
#[must_use]
pub fn stats_dir_from(raw: Option<&str>) -> Option<std::path::PathBuf> {
    raw.map(str::trim)
        .filter(|v| !v.is_empty())
        .map(std::path::PathBuf::from)
}

/// Set to `1` to record persist and claim durations (issue #2011).
///
/// The scenario notes then give their percentiles. Without it, the bench
/// keeps `NoOpMetrics`, so a published run pays nothing.
pub const COMMIT_PROBE_ENV_VAR: &str = "HARVEST_BENCH_COMMIT_PROBE";

/// Whether the [`COMMIT_PROBE_ENV_VAR`] value turns the probe on.
#[must_use]
pub fn commit_probe_enabled(raw: Option<&str>) -> bool {
    raw.is_some_and(|value| value.trim() == "1")
}

/// The value at `percent` of `sorted`, in milliseconds.
fn percentile_ms(sorted: &[f64], percent: usize) -> f64 {
    sorted[(sorted.len() - 1) * percent / 100] * 1e3
}

/// The probe notes of one scenario cell.
///
/// `persist` and `claim` are durations in seconds. `workflows` is the number
/// of workflows that the cell completed.
#[must_use]
pub fn commit_probe_notes(persist: &[f64], claim: &[f64], workflows: usize) -> Vec<String> {
    if persist.is_empty() {
        return vec!["commit probe: no samples".to_string()];
    }
    let sorted = |samples: &[f64]| {
        let mut sorted = samples.to_vec();
        sorted.sort_by(f64::total_cmp);
        sorted
    };
    let persist = sorted(persist);
    #[allow(
        clippy::cast_precision_loss,
        reason = "sample counts here are far below 2^53"
    )]
    let per_workflow = persist.len() as f64 / workflows.max(1) as f64;
    let mut notes = vec![format!(
        "commit probe: {} persists, p50 {:.2} ms, p99 {:.2} ms, {per_workflow:.2} per workflow",
        persist.len(),
        percentile_ms(&persist, 50),
        percentile_ms(&persist, 99)
    )];
    if !claim.is_empty() {
        let claim = sorted(claim);
        notes.push(format!(
            "commit probe: {} claim attempts, empty polls included, p50 {:.2} ms, p99 {:.2} ms",
            claim.len(),
            percentile_ms(&claim, 50),
            percentile_ms(&claim, 99)
        ));
    }
    notes
}

/// The claim notes of one cell, one per claim kind with samples (issue
/// #2248).
///
/// Each pair is a kind and a duration in seconds. A sample is one claim
/// statement, not one row. A batch statement gives one sample for all its
/// rows. Its kind is `workflow` when any of its rows is a workflow task.
#[must_use]
pub fn claim_kind_notes(claims: &[(autumn_harvest::telemetry::ClaimKind, f64)]) -> Vec<String> {
    autumn_harvest::telemetry::ClaimKind::ALL
        .iter()
        .filter_map(|kind| {
            let mut samples: Vec<f64> = claims
                .iter()
                .filter(|(k, _)| k == kind)
                .map(|(_, s)| *s)
                .collect();
            if samples.is_empty() {
                return None;
            }
            samples.sort_by(f64::total_cmp);
            #[allow(
                clippy::cast_precision_loss,
                reason = "sample counts here are far below 2^53"
            )]
            let mean = samples.iter().sum::<f64>() / samples.len() as f64 * 1e3;
            Some(format!(
                "commit probe: {} {} claims, mean {mean:.2} ms, p50 {:.2} ms, p99 {:.2} ms",
                samples.len(),
                kind.as_str(),
                percentile_ms(&samples, 50),
                percentile_ms(&samples, 99)
            ))
        })
        .collect()
}

/// The persist-phase note of one cell (issue #2248).
///
/// Each pair is a phase and a duration in seconds. Each decision persist
/// records every phase once, so the commit count is the persist count.
#[must_use]
pub fn persist_phase_notes(
    phases: &[(autumn_harvest::telemetry::PersistPhase, f64)],
) -> Vec<String> {
    use autumn_harvest::telemetry::PersistPhase;
    let persists = phases
        .iter()
        .filter(|(p, _)| *p == PersistPhase::Commit)
        .count();
    if persists == 0 {
        return Vec::new();
    }
    let sum_of = |phase: PersistPhase| -> f64 {
        phases
            .iter()
            .filter(|(p, _)| *p == phase)
            .map(|(_, s)| s)
            .sum()
    };
    let total: f64 = phases.iter().map(|(_, s)| s).sum();
    let parts: Vec<String> = PersistPhase::ALL
        .iter()
        .map(|phase| {
            let sum = sum_of(*phase);
            #[allow(
                clippy::cast_precision_loss,
                reason = "persist counts here are far below 2^53"
            )]
            let mean = sum / persists as f64 * 1e3;
            let share = if total > 0.0 {
                sum / total * 100.0
            } else {
                0.0
            };
            format!("{} {mean:.2} ms ({share:.1}%)", phase.as_str())
        })
        .collect();
    vec![format!(
        "commit probe: {persists} decision persists, mean per phase: {}",
        parts.join(", ")
    )]
}

/// What a teardown with stats left undone, by kind.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TeardownReport {
    /// Stats snapshots that failed. The databases may still be dropped.
    pub stats: Vec<String>,
    /// Databases that could not be dropped.
    pub drops: Vec<String>,
}

/// One report note per failure kind, so a failed snapshot never reads as a
/// leaked database.
#[must_use]
pub fn teardown_notes(report: &TeardownReport) -> Vec<String> {
    let mut notes = Vec::new();
    if !report.drops.is_empty() {
        notes.push(format!(
            "could not drop {} benchmark database(s): {}",
            report.drops.len(),
            report.drops.join("; ")
        ));
    }
    if !report.stats.is_empty() {
        notes.push(format!(
            "stats snapshot failed for {} shard(s): {}",
            report.stats.len(),
            report.stats.join("; ")
        ));
    }
    notes
}

/// The file label of one shard snapshot, unique per scenario and shard.
#[must_use]
pub fn stats_label(scenario: BenchScenario, shards: usize, shard: usize) -> String {
    format!("{}-{shards}shards-s{shard}", scenario.as_str())
}

/// Parse a comma-separated scenario filter into the scenarios it selects.
///
/// An empty or absent filter selects the published matrix, [`BenchScenario::all`].
/// A capacity arm runs only when a filter names it. An unknown id selects
/// nothing for that entry. [`unknown_scenario_ids`] reports it, so a typo
/// gives a named complaint and not a silently empty run.
#[must_use]
pub fn selected_scenarios(filter: Option<&str>) -> Vec<BenchScenario> {
    let Some(filter) = filter.map(str::trim).filter(|f| !f.is_empty()) else {
        return BenchScenario::all().to_vec();
    };
    let wanted: Vec<&str> = filter
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    BenchScenario::known()
        .into_iter()
        .filter(|s| wanted.iter().any(|entry| s.matches_filter_entry(entry)))
        .collect()
}

/// Entries of a scenario filter that name no scenario.
#[must_use]
pub fn unknown_scenario_ids(filter: Option<&str>) -> Vec<String> {
    let Some(filter) = filter.map(str::trim).filter(|f| !f.is_empty()) else {
        return Vec::new();
    };
    filter
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter(|s| {
            !BenchScenario::known()
                .iter()
                .any(|known| known.matches_filter_entry(s))
        })
        .map(str::to_owned)
        .collect()
}

/// Entries of a shard-count filter that name no published shard count.
///
/// The counterpart of [`unknown_scenario_ids`] (PR #1282). Without it,
/// `HARVEST_BENCH_SHARDS=1,3` silently runs only the 1-shard cells and appears
/// to accept the whole request. `=3` runs nothing and then prints the
/// unrelated "no Postgres" guidance. Such a reproduction looks like it
/// succeeded and did not.
#[must_use]
pub fn unknown_shard_counts(filter: Option<&str>) -> Vec<String> {
    let Some(filter) = filter.map(str::trim).filter(|f| !f.is_empty()) else {
        return Vec::new();
    };
    filter
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter(|s| !s.parse::<u32>().is_ok_and(|c| SHARD_COUNTS.contains(&c)))
        .map(str::to_owned)
        .collect()
}

/// Parse a comma-separated shard-count filter, keeping only counts the
/// published matrix covers.
#[must_use]
pub fn selected_shard_counts(filter: Option<&str>) -> Vec<u32> {
    let Some(filter) = filter.map(str::trim).filter(|f| !f.is_empty()) else {
        return SHARD_COUNTS.to_vec();
    };
    let wanted: Vec<u32> = filter
        .split(',')
        .filter_map(|s| s.trim().parse::<u32>().ok())
        .collect();
    SHARD_COUNTS
        .into_iter()
        .filter(|c| wanted.contains(c))
        .collect()
}

impl BenchScenario {
    /// Stable identifier used in report tables, in `docs/benchmarks.md`, and in
    /// the baseline table.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Throughput => "throughput",
            Self::DispatchLatency => "dispatch_latency",
            Self::SignalRoundtrip => "signal_roundtrip",
            Self::ReplayThroughput => "replay_throughput",
            Self::Capacity(CapacityArm::Noop) => "capacity_noop",
            Self::Capacity(CapacityArm::Canonical) => "capacity_canonical",
        }
    }

    /// Every scenario, in report order. Throughput leads because an evaluator
    /// reads it first. Replay trails because it is the control, not a claim
    /// about the engine's end-to-end capacity.
    #[must_use]
    pub const fn all() -> [Self; 4] {
        [
            Self::Throughput,
            Self::DispatchLatency,
            Self::SignalRoundtrip,
            Self::ReplayThroughput,
        ]
    }

    /// The opt-in capacity arms, in report order.
    ///
    /// They stay out of [`Self::all`]. A capacity ladder takes minutes per
    /// cell, and it has no published baseline at every shard count.
    #[must_use]
    pub const fn capacity() -> [Self; 2] {
        [
            Self::Capacity(CapacityArm::Noop),
            Self::Capacity(CapacityArm::Canonical),
        ]
    }

    /// Every scenario a filter can name: the published matrix, then the
    /// capacity arms.
    #[must_use]
    pub const fn known() -> [Self; 6] {
        let [throughput, dispatch, signal, replay] = Self::all();
        let [noop, canonical] = Self::capacity();
        [throughput, dispatch, signal, replay, noop, canonical]
    }

    /// Whether a filter entry selects this scenario.
    ///
    /// An entry matches its own id. [`CAPACITY_FILTER_ALIAS`] also matches
    /// each capacity arm.
    #[must_use]
    pub fn matches_filter_entry(self, entry: &str) -> bool {
        entry == self.as_str()
            || (entry == CAPACITY_FILTER_ALIAS && matches!(self, Self::Capacity(_)))
    }

    /// Whether the scenario needs a live Postgres. Replay is in-memory.
    #[must_use]
    pub const fn needs_database(self) -> bool {
        !matches!(self, Self::ReplayThroughput)
    }

    /// Whether the scenario is paced at a fixed *rate*. `Throughput` is not:
    /// its load is bounded by population (a closed loop) rather than by rate,
    /// because the rate is the thing being measured. `ReplayThroughput` drives
    /// no queue at all. Pacing keeps the p99 of the two latency scenarios a
    /// statement about the dispatch and signal paths, not about queue depth.
    #[must_use]
    pub const fn is_paced(self) -> bool {
        matches!(
            self,
            Self::DispatchLatency | Self::SignalRoundtrip | Self::Capacity(_)
        )
    }
}

/// Size of the discarded warmup batch that runs before a measured batch.
///
/// A fifth of the measured batch, but never zero for a non-empty one. The
/// measured window must not be the one in which connection pools fill,
/// prepared statements are first planned and the worker's caches are cold.
#[must_use]
pub fn warmup_batch_for(measured: usize) -> usize {
    if measured == 0 {
        return 0;
    }
    (measured / WARMUP_DIVISOR).max(1)
}

/// Drop the leading tenth of a sample set as warmup, applied *after*
/// collection so a run cut short still reports the samples it took.
///
/// A set smaller than [`SAMPLE_WARMUP_DIVISOR`] survives intact. This rule
/// prevents a run that discards every sample and then publishes `0.00 ms`.
/// [`latency_soundness`] refuses to publish the thin set that results.
#[must_use]
pub fn measured_samples(samples: &[f64]) -> &[f64] {
    let drop = samples.len() / SAMPLE_WARMUP_DIVISOR;
    &samples[drop..]
}

/// Completions per second, or `None` for a degenerate window.
///
/// `None` rather than `inf` or `0.0`: a zero-length window or a run that
/// completed nothing has no rate, and the renderer prints `n/a` for it.
#[must_use]
pub fn throughput_per_sec(completions: usize, window: Duration) -> Option<f64> {
    let secs = window.as_secs_f64();
    if completions == 0 || !secs.is_finite() || secs <= 0.0 {
        return None;
    }
    #[allow(
        clippy::cast_precision_loss,
        reason = "completion counts here are far below 2^53"
    )]
    Some(completions as f64 / secs)
}

/// Reasons a latency headline must not be published, empty when sound.
///
/// Three independent ways a percentile here can be a lie:
///
/// * too few post-warmup samples to have a p99 at all;
/// * **negative** samples, which only host-to-database clock skew can
///   produce. They are reported, not clamped to zero. Clamping would hide the
///   error term the reader needs (see the module docs on clocks);
/// * task rows with a NULL `created_at` (the column is nullable for
///   pre-upgrade rows), which yield no sample and would otherwise silently
///   shrink the population.
#[must_use]
pub fn latency_soundness(
    sample_count: usize,
    negative_samples: usize,
    missing_timestamps: usize,
) -> Vec<String> {
    let mut reasons = Vec::new();
    if sample_count < MIN_LATENCY_SAMPLES {
        reasons.push(format!(
            "only {sample_count} post-warmup samples; a published percentile needs \
             at least {MIN_LATENCY_SAMPLES}"
        ));
    }
    if negative_samples > 0 {
        reasons.push(format!(
            "{negative_samples} negative latency sample(s): the host clock read \
             earlier than the database clock, so the published offset is not the \
             whole skew"
        ));
    }
    if missing_timestamps > 0 {
        reasons.push(format!(
            "{missing_timestamps} task row(s) had a NULL created_at and produced \
             no sample"
        ));
    }
    reasons
}

/// Reasons a throughput headline must not be published, empty when sound.
///
/// A rate is meaningful only if the run drained what it was asked to drain.
/// It must drain enough to be a rate, not an anecdote. It must also use every
/// shard it claims to be a number *for*. The last rule stops a "4-shard"
/// figure produced by two shards.
#[must_use]
pub fn throughput_soundness(
    requested: usize,
    completed: usize,
    per_shard_completions: &[u64],
) -> Vec<String> {
    let mut reasons = Vec::new();
    if completed < requested {
        reasons.push(format!(
            "drain truncated: {completed} of {requested} workflows completed"
        ));
    }
    if completed < MIN_THROUGHPUT_COMPLETIONS {
        reasons.push(format!(
            "only {completed} completions; a published rate needs at least \
             {MIN_THROUGHPUT_COMPLETIONS}"
        ));
    }
    for (idx, count) in per_shard_completions.iter().enumerate() {
        if *count == 0 {
            reasons.push(format!(
                "shard {idx} completed nothing; this is not a \
                 {}-shard measurement",
                per_shard_completions.len()
            ));
        }
    }
    reasons
}

/// Largest host-to-database clock offset, as a fraction of the measured p50,
/// that a dispatch cell may publish through.
///
/// The dispatch measurement is the one number here that spans two clocks. On a
/// single host the offset is tens of microseconds against tens of
/// milliseconds, and this never binds. Against a database on another machine,
/// the offset can dominate. The 2% cap stops a 30 ms skew from being
/// published as 30 ms of engine latency. The notes print the offset beside it.
pub const MAX_CLOCK_OFFSET_FRACTION_OF_P50: f64 = 0.02;

/// Reasons a dispatch cell's two-clock measurement must not be published.
///
/// Takes the offset probed *before* the measured window and the one probed
/// after. A single probe cannot tell a steady offset from a drifting one. A
/// steady offset is small enough to ignore in practice. A drifting one
/// contaminates the samples unevenly.
#[must_use]
pub fn clock_offset_soundness(before: &[f64], after: &[f64], p50_ms: f64) -> Vec<String> {
    let mut reasons = Vec::new();
    if !p50_ms.is_finite() || p50_ms <= 0.0 {
        return reasons;
    }
    let ceiling = p50_ms * MAX_CLOCK_OFFSET_FRACTION_OF_P50;
    let worst = before
        .iter()
        .chain(after)
        .copied()
        .fold(0.0_f64, |acc, o| acc.max(o.abs()));
    if worst > ceiling {
        reasons.push(format!(
            "the host-to-database clock offset reached {worst:.3} ms, more than \
             {:.0}% of the {p50_ms:.2} ms p50 this cell would publish; a dispatch latency \
             measured across two clocks that far apart is mostly skew",
            MAX_CLOCK_OFFSET_FRACTION_OF_P50 * 100.0,
        ));
    }
    // Drift between the two probes contaminates samples unevenly across the
    // window, so it is worth naming separately from the absolute size.
    for (idx, (b, a)) in before.iter().zip(after).enumerate() {
        let drift = (a - b).abs();
        if drift > ceiling {
            reasons.push(format!(
                "shard {idx}'s host-to-database offset drifted {drift:.3} ms across the \
                 measured window ({b:+.3} -> {a:+.3} ms)"
            ));
        }
    }
    reasons
}

/// Smallest fraction of the dispatches that ran which must have produced a
/// sample.
pub const MIN_DISPATCH_SAMPLE_COVERAGE: f64 = 0.90;

/// Reasons a dispatch cell's sample population is too far below the population
/// that actually ran.
///
/// [`latency_soundness`]'s floor is an absolute minimum (200); it cannot notice
/// that 250 samples came out of 4 800 dispatches. This does.
#[must_use]
pub fn dispatch_population_soundness(
    expected: usize,
    collected: usize,
    redispatched: usize,
    unrecorded: usize,
) -> Vec<String> {
    let mut reasons = Vec::new();
    if expected > 0 {
        #[allow(
            clippy::cast_precision_loss,
            reason = "dispatch counts are thousands, far below 2^53"
        )]
        let coverage = collected as f64 / expected as f64;
        if coverage < MIN_DISPATCH_SAMPLE_COVERAGE {
            reasons.push(format!(
                "only {collected} of {expected} activity dispatches produced a sample \
                 ({:.1}%); the published percentiles would describe a population this run \
                 cannot account for",
                coverage * 100.0,
            ));
        }
    }
    if redispatched > 0 {
        reasons.push(format!(
            "{redispatched} activity task row(s) were dispatched more than once, so a \
             re-delivery delay would be indistinguishable from dispatch latency"
        ));
    }
    if unrecorded > 0 {
        reasons.push(format!(
            "{unrecorded} activity dispatch(es) carried no task id and produced no sample"
        ));
    }
    reasons
}

/// Reasons a scenario's discarded warmup population did not actually drain.
///
/// A warmup that did not finish is not warmup — it is background load inside
/// the measured window, competing for the same worker slots.
#[must_use]
pub fn warmup_soundness(scenario: &str, requested: usize, per_shard: &[u64]) -> Vec<String> {
    let drained = per_shard.iter().sum::<u64>();
    let drained = usize::try_from(drained).unwrap_or(usize::MAX);
    if drained < requested {
        return vec![format!(
            "the {scenario} warmup population did not drain ({drained} of {requested}); the \
             remainder was still running inside the measured window"
        )];
    }
    Vec::new()
}

/// Largest spread between the replay control's readings across a sweep before
/// the sweep is called out as noisy.
///
/// Replay is in-memory and shard-invariant, so any spread across the shard
/// counts is the reference box, not the engine.
pub const REPLAY_CONTROL_DRIFT_PCT: f64 = 10.0;

/// Peak-to-peak spread of the replay control across a sweep, in percent of the
/// largest reading, or `None` when there is nothing to compare.
///
/// This comparison makes the control do its job. Nothing else in the report
/// compares the three replay cells *against each other*. Each one alone always
/// looks fine.
#[must_use]
pub fn replay_control_drift_pct(readings: &[f64]) -> Option<f64> {
    if readings.len() < 2 {
        return None;
    }
    let max = readings.iter().copied().fold(f64::MIN, f64::max);
    let min = readings.iter().copied().fold(f64::MAX, f64::min);
    if !max.is_finite() || !min.is_finite() || max <= 0.0 {
        return None;
    }
    Some((max - min) / max * 100.0)
}

/// Whether a paced scenario held its target start rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pacing {
    Held,
    Saturated,
}

/// Compare an achieved start rate against the target it was paced at.
///
/// A zero or non-finite target is [`Pacing::Saturated`], not a division by
/// zero. A scenario that paced at no rate held nothing.
#[must_use]
pub fn pacing_verdict(target_per_sec: f64, achieved_per_sec: f64) -> Pacing {
    if !target_per_sec.is_finite() || target_per_sec <= 0.0 || !achieved_per_sec.is_finite() {
        return Pacing::Saturated;
    }
    if achieved_per_sec / target_per_sec >= PACING_HOLD_RATIO {
        Pacing::Held
    } else {
        Pacing::Saturated
    }
}

/// Whether a paced scenario held its target rate on **every** shard.
///
/// An aggregate rate cannot answer this. A sender can drive shard 0 at four
/// times the per-shard target while shards 1-3 idle, then move on. It achieves
/// exactly the aggregate target, but not the intended load shape. Its
/// percentiles describe a saturated single shard, not the unsaturated sweep the
/// page claims. The weakest shard decides.
#[must_use]
pub fn per_shard_pacing_verdict(target_per_shard: f64, achieved_per_shard: &[f64]) -> Pacing {
    if achieved_per_shard.is_empty() {
        return Pacing::Saturated;
    }
    if achieved_per_shard
        .iter()
        .all(|achieved| pacing_verdict(target_per_shard, *achieved) == Pacing::Held)
    {
        Pacing::Held
    } else {
        Pacing::Saturated
    }
}

/// Outcome of comparing a fresh run against a published baseline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReproVerdict {
    Within,
    Outside,
}

/// Signed relative error of `measured` against `baseline`, in percent.
///
/// Signed on purpose: "12% faster" and "12% slower" are different news, and a
/// magnitude-only figure hides which one a reader is looking at.
#[must_use]
pub fn relative_error_pct(measured: f64, baseline: f64) -> Option<f64> {
    if !measured.is_finite() || !baseline.is_finite() || baseline == 0.0 {
        return None;
    }
    Some((measured - baseline) / baseline * 100.0)
}

/// Whether a fresh measurement reproduces a published baseline.
///
/// The tolerance is an **inclusive** band: exactly at +/-15% reproduces. A
/// measurement with no computable relative error (a zero or non-finite
/// baseline) is [`ReproVerdict::Outside`] — it is not evidence of
/// reproduction.
#[must_use]
pub fn repro_verdict(measured: f64, baseline: f64, tolerance_pct: f64) -> ReproVerdict {
    match relative_error_pct(measured, baseline) {
        Some(err) if err.abs() <= tolerance_pct => ReproVerdict::Within,
        _ => ReproVerdict::Outside,
    }
}

/// Sustained throughput from a sorted list of completion instants, in seconds
/// on any common epoch.
///
/// Takes the **middle half** of the drain: the rate between the 25th and 75th
/// percentile completion. A whole-drain rate includes the ramp-up, while
/// workers fill their concurrency slots. It also includes the drain-down, as
/// the last workflows finish against an empty queue. Neither is the sustained
/// rate an operator sizes against. Returns `None` when the population is too
/// thin to have a middle half or when that half took no measurable time.
#[must_use]
pub fn steady_state_throughput(sorted_completion_secs: &[f64]) -> Option<f64> {
    let (lo, hi) = steady_state_window(sorted_completion_secs)?;
    let n = sorted_completion_secs.len();
    let count = (n * 3 / 4) - (n / 4);
    let window = hi - lo;
    #[allow(
        clippy::cast_precision_loss,
        reason = "completion counts here are far below 2^53"
    )]
    Some(count as f64 / window)
}

/// The `(start, end)` instants of the middle-half window
/// [`steady_state_throughput`] measures over, in the same units as its input.
///
/// Exposed so a runner can assert that seeding finished *before* the measured
/// window opened. A window that overlaps seeding measures how fast the harness
/// inserts rows, not how fast the engine drains them.
#[must_use]
pub fn steady_state_window(sorted_completion_secs: &[f64]) -> Option<(f64, f64)> {
    let n = sorted_completion_secs.len();
    if n < MIN_THROUGHPUT_COMPLETIONS {
        return None;
    }
    let lo = n / 4;
    let hi = n * 3 / 4;
    if hi <= lo {
        return None;
    }
    let (start, end) = (sorted_completion_secs[lo], sorted_completion_secs[hi]);
    let window = end - start;
    if !window.is_finite() || window <= 0.0 {
        return None;
    }
    Some((start, end))
}

/// Mean of a set of in-flight observations.
#[must_use]
pub fn mean_inflight(samples: &[usize]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    #[allow(
        clippy::cast_precision_loss,
        reason = "in-flight counts are tens, far below 2^53"
    )]
    let total: f64 = samples.iter().map(|n| *n as f64).sum();
    #[allow(clippy::cast_precision_loss, reason = "sample counts are small")]
    Some(total / samples.len() as f64)
}

/// Reasons a closed-loop throughput figure is feeder-bound on **any** shard.
///
/// The per-shard form of [`inflight_soundness`], and the same lesson the
/// pacing gate learned earlier in PR #1282. A mean over every shard's samples
/// lets well-fed shards hide a starved one. Four shards at 32, 32, 32 and 28
/// average 31 against a floor of 28.8 and pass. But the shard that missed its
/// target bounds the aggregate rate the cell publishes. Each shard is judged
/// against the target it was actually given.
#[must_use]
pub fn per_shard_inflight_soundness(target: usize, per_shard_means: &[Option<f64>]) -> Vec<String> {
    if per_shard_means.is_empty() {
        return vec!["no in-flight observations were collected".to_owned()];
    }
    let mut reasons = Vec::new();
    for (shard, mean) in per_shard_means.iter().enumerate() {
        for reason in inflight_soundness(target, *mean) {
            reasons.push(format!("shard {shard}: {reason}"));
        }
    }
    reasons
}

/// The middle half of an ordered observation series.
///
/// The in-flight evidence must describe the same window the headline rate is
/// computed over ([`steady_state_window`]). An average over the whole loop
/// includes the drain-down tail, where the population decays to zero by
/// construction. On a short run, that tail fires [`inflight_soundness`]
/// against a sound measurement.
#[must_use]
pub fn steady_state_slice<T>(samples: &[T]) -> &[T] {
    let n = samples.len();
    if n < 4 {
        return samples;
    }
    &samples[n / 4..n * 3 / 4]
}

/// Reasons a closed-loop throughput figure is *feeder*-bound rather than
/// engine-bound, empty when it is engine-bound.
///
/// The throughput scenario holds a fixed number of workflows in flight and
/// tops the population back up as runs complete. That measures the engine only
/// while the harness keeps the target populated. If the feeder falls behind,
/// the published rate is "how fast this harness starts workflows", which is
/// not a fact about Harvest. The observed mean in-flight population is the
/// evidence, and it is published next to the number.
#[must_use]
pub fn inflight_soundness(target: usize, mean: Option<f64>) -> Vec<String> {
    let Some(mean) = mean else {
        return vec!["no in-flight observations were collected".to_owned()];
    };
    #[allow(
        clippy::cast_precision_loss,
        reason = "in-flight targets are tens, far below 2^53"
    )]
    let floor = target as f64 * INFLIGHT_HOLD_RATIO;
    if mean < floor {
        return vec![format!(
            "the harness held only {mean:.1} workflows in flight against a target of {target}; \
             this rate is bounded by how fast the harness could start workflows, not by the \
             engine"
        )];
    }
    Vec::new()
}

// ── Host layout (pure) ─────────────────────────────────────────────────────

/// Where a cell's shard databases run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostLayout {
    /// Shards in the cell.
    pub shards: usize,
    /// Distinct database hosts, sorted.
    pub hosts: Vec<String>,
    /// Whether a database host is the bench host itself.
    pub loopback: bool,
}

impl HostLayout {
    /// Whether two or more shards share one database host.
    #[must_use]
    pub const fn shares_a_host(&self) -> bool {
        self.hosts.len() < self.shards
    }

    /// The host-layout note a cell prints.
    #[must_use]
    pub fn note(&self) -> String {
        let mut note = format!(
            "host layout: {} shard(s) on {} database host(s) ({})",
            self.shards,
            self.hosts.len(),
            self.hosts.join(", "),
        );
        if self.loopback {
            note.push_str("; a database shares the bench host with the workers and the generator");
        }
        if self.shares_a_host() {
            note.push_str("; the shards share a host, so this cell is not a scaling result");
        }
        note
    }
}

/// The lowercase host of a Postgres URL. A URL with no host is a local
/// socket and reads as `localhost`.
#[must_use]
pub fn database_host(url: &str) -> String {
    let rest = url.split_once("://").map_or("", |(_, rest)| rest);
    let authority = rest.split(['/', '?']).next().unwrap_or_default();
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let host = if host_port.starts_with('[') {
        host_port
            .split_once(']')
            .map_or(host_port, |(inner, _)| &host_port[..=inner.len()])
    } else {
        host_port.split(':').next().unwrap_or_default()
    };
    if host.is_empty() {
        "localhost".to_owned()
    } else {
        host.to_ascii_lowercase()
    }
}

/// Whether `host` names the bench host itself.
#[must_use]
pub fn is_loopback(host: &str) -> bool {
    host == "localhost" || host == "[::1]" || host.starts_with("127.")
}

/// The host layout of a set of shard URLs.
#[must_use]
pub fn host_layout<'a>(urls: impl IntoIterator<Item = &'a str>) -> HostLayout {
    let mut shards = 0;
    let mut hosts = std::collections::BTreeSet::new();
    let mut loopback = false;
    for url in urls {
        shards += 1;
        let host = database_host(url);
        // Every spelling of the bench host is one host.
        if is_loopback(&host) {
            loopback = true;
            hosts.insert("localhost".to_owned());
        } else {
            hosts.insert(host);
        }
    }
    HostLayout {
        shards,
        hosts: hosts.into_iter().collect(),
        loopback,
    }
}

// ── Report model (pure) ────────────────────────────────────────────────────

/// One published metric of one scenario run. `None` renders as `n/a`.
#[derive(Debug, Clone, PartialEq)]
pub struct Metric {
    pub key: &'static str,
    pub value: Option<f64>,
}

impl Metric {
    #[must_use]
    pub const fn new(key: &'static str, value: Option<f64>) -> Self {
        Self { key, value }
    }
}

/// One (scenario, shard count) cell of the published matrix.
#[derive(Debug, Clone, PartialEq)]
pub struct ScenarioReport {
    pub scenario: BenchScenario,
    pub shards: u32,
    pub metrics: Vec<Metric>,
    /// Context a reader needs but that is not a headline (pacing achieved,
    /// measured clock offset, per-shard split).
    pub notes: Vec<String>,
    /// Non-empty when this cell must not be read as a published number.
    pub unsound: Vec<String>,
}

impl ScenarioReport {
    #[must_use]
    pub fn metric(&self, key: &str) -> Option<f64> {
        self.metrics
            .iter()
            .find(|m| m.key == key)
            .and_then(|m| m.value)
    }

    #[must_use]
    pub const fn is_sound(&self) -> bool {
        self.unsound.is_empty()
    }
}

/// Render one metric value for a report table.
#[must_use]
pub fn render_value(value: Option<f64>) -> String {
    value.map_or_else(|| "n/a".to_owned(), |v| format!("{v:.2}"))
}

/// Render the scenario matrix as a Markdown table.
///
/// The published results file is this function's output, not a hand-typed
/// table. So every number in the doc came from a run of the suite.
#[must_use]
pub fn render_matrix(reports: &[ScenarioReport]) -> String {
    let mut out = String::from("| scenario | shards | metric | value | sound |\n");
    out.push_str("|:--|--:|:--|--:|:--|\n");
    for report in reports {
        for metric in &report.metrics {
            use std::fmt::Write as _;
            let _ = writeln!(
                out,
                "| `{}` | {} | `{}` | {} | {} |",
                report.scenario.as_str(),
                report.shards,
                metric.key,
                render_value(metric.value),
                if report.is_sound() { "yes" } else { "**no**" },
            );
        }
    }
    out
}

// ── Deployment configuration (published in `docs/benchmarks.md`) ──────────
//
// These live in the pure section, not beside the code that uses them. So the
// docs-drift guard can pin them into the published page. That guard runs on
// every OS with no `db` feature. Issue #941 AC2 asks for "a documented
// worker/concurrency configuration". Documented means a reader can see it on
// the page, not only in the output of a run they have not done yet.

/// Worker tasks per shard. One worker per shard is the deployment shape the
/// shard-count sweep is a statement about: adding a shard adds its worker.
pub const WORKERS_PER_SHARD: usize = 1;
/// Concurrent workflow tasks per worker.
pub const MAX_CONCURRENT_WORKFLOWS: usize = 8;
/// Concurrent activity tasks per worker.
pub const MAX_CONCURRENT_ACTIVITIES: usize = 16;
/// Fallback poll interval. The reference run also wires LISTEN/NOTIFY per
/// shard, so this bounds how long a *missed* notification can cost.
pub const POLL_INTERVAL_MS: u64 = 25;
/// Connections per shard pool. At or above the worker's total concurrency
/// so a measurement never includes pool-checkout queueing.
pub const POOL_SIZE_PER_SHARD: usize = 32;
/// Workflows completed per shard in the throughput scenario's measured
/// population.
pub const THROUGHPUT_WORKFLOWS_PER_SHARD: usize = 1_200;
/// Workflows the closed-loop feeder holds in flight per shard.
///
/// **Four times** [`MAX_CONCURRENT_WORKFLOWS`]. So the worker is never starved,
/// and the queue never becomes the measurement.
///
/// Deliberately shallow. A pre-loaded backlog would measure the
/// **claim-depth** curve instead. Claim cost grows superlinearly with pending
/// backlog depth, which is the published finding of issue #786. The figure
/// would then depend on the point in the drain, not on sustained capacity.
///
/// The larger number is more flattering, so the reason this is not larger
/// matters. Calibration on the reference box measured ~23 workflows/s at 32 in
/// flight and ~28/s at 128. But 128 is *sixteen* times the worker's eight
/// workflow slots. It holds ~120 workflows **pending** per shard for the whole
/// measured window. That extra ~20% comes from measuring deeper into the
/// claim-depth curve. This scenario was redesigned to stop re-publishing that
/// curve under an end-to-end label. The slower number is the honest one. 384
/// is refused outright, because the feeder can no longer hold the population
/// (see [`inflight_soundness`]).
///
/// A reader can get the deeper figure with `HARVEST_BENCH_INFLIGHT=128`. The
/// report prints the population actually held beside the rate, so the two
/// cannot be confused.
pub const THROUGHPUT_INFLIGHT_PER_SHARD: usize = 4 * MAX_CONCURRENT_WORKFLOWS;
/// Connections the feeder starts workflows over, per shard. One connection
/// caps the feeder at roughly 285 starts/s. The engine can complete that many,
/// so the harness would silently become the limiter.
pub const FEEDER_CONNECTIONS_PER_SHARD: usize = 4;
/// Target start rate for the paced scenarios, per shard.
///
/// Roughly **30%** of the saturated rate the throughput scenario measures on
/// the reference box, so the queue these latencies are measured against
/// stays shallow. Pacing at 70% of capacity would publish a p99 that is
/// mostly queueing. [`Pacing`] reports when the box could not hold the pace.
/// A target well clear of saturation keeps that case from arising.
pub const PACED_STARTS_PER_SEC_PER_SHARD: f64 = 8.0;
/// Workflows started per shard in the dispatch-latency scenario.
pub const DISPATCH_WORKFLOWS_PER_SHARD: usize = 400;
/// Workflows parked on a signal per shard in the round-trip scenario.
pub const SIGNAL_WORKFLOWS_PER_SHARD: usize = 400;
/// Queue every bench workflow and activity is dispatched on.
pub const BENCH_QUEUE: &str = "default";

/// Resolved in-flight population per shard for this run.
#[must_use]
pub fn inflight_target() -> usize {
    positive_override(
        std::env::var(INFLIGHT_ENV_VAR).ok().as_deref(),
        THROUGHPUT_INFLIGHT_PER_SHARD,
    )
}

/// Resolved measured completions per shard for this run.
#[must_use]
pub fn measured_workflows_per_shard() -> usize {
    positive_override(
        std::env::var(WORKFLOWS_ENV_VAR).ok().as_deref(),
        THROUGHPUT_WORKFLOWS_PER_SHARD,
    )
}

/// Wall-clock ceiling for one scenario at one shard count. A scenario that
/// hits it reports what it collected and is marked unsound rather than
/// parking the whole suite.
///
/// This is a *cooperative* deadline: a scenario runner starts its own clock
/// against it only after `setup_shards` returns, and checks it between its
/// own awaits. [`CELL_HARD_TIMEOUT_SECS`] is the outer, uncooperative ceiling
/// on top of it.
pub const SCENARIO_BUDGET_SECS: u64 = 900;

/// Extra wall-clock room [`CELL_HARD_TIMEOUT_SECS`] gives a cell beyond
/// [`SCENARIO_BUDGET_SECS`], to cover provisioning and teardown -- both of
/// which run outside the scenario's own cooperative deadline.
///
/// Provisioning is normally seconds, not minutes. This margin is generous on
/// purpose. It exists so a merely slow provisioning step can never make the
/// hard outer timeout fire early. An early fire would cut short a
/// partial-but-sound report and skip its teardown for no reason. A
/// connect or query that is genuinely wedged is still caught -- just within
/// this wider ceiling rather than exactly [`SCENARIO_BUDGET_SECS`].
pub const CELL_PROVISIONING_GRACE_SECS: u64 = 300;

/// The hard wall-clock ceiling `await_cell` enforces on one whole cell:
/// provisioning, the scenario's own cooperative deadline, and teardown.
pub const CELL_HARD_TIMEOUT_SECS: u64 = SCENARIO_BUDGET_SECS + CELL_PROVISIONING_GRACE_SECS;

/// Bound on [`wait_for_census_to_clear`] after a timed-out cell.
///
/// A worker or connection task normally notices its `abort()` within one
/// scheduling tick. This only guards against one that never does, so the
/// sweep behind it is delayed, not hung, if that ever happens.
pub const CENSUS_CLEAR_TIMEOUT_SECS: u64 = 30;

/// Bound on sweeping one server this run does not select (see
/// `provision_independent_servers`).
///
/// An unreachable server fails fast: nothing listens, so the connection is
/// refused immediately. This instead guards a server that accepts the
/// connection and then never answers. Without a bound, a single such
/// server would stall this best-effort sweep for the whole outer cell
/// ceiling, on every database-backed cell in the sweep.
pub const OMITTED_SERVER_SWEEP_TIMEOUT_SECS: u64 = 15;

/// How long to wait after every signal workflow's handler has reached
/// `wait_for_signal` before the first signal is sent, so the suspension has
/// committed.
pub const SIGNAL_PARK_SETTLE: std::time::Duration = std::time::Duration::from_secs(2);

/// Ceiling on any single read of the signal endpoint's socket, both ends.
///
/// Generous against a loopback round trip of tens of milliseconds. It turns
/// "this will never answer" into a failed sample the report can name, not a
/// parked scenario.
pub const SIGNAL_SOCKET_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

// ── HTTP framing (pure) ────────────────────────────────────────────────────

/// The signal route, mirroring the plugin's
/// `POST /workflows/{id}/signal/{signal_name}` under its `/api/harvest` nest.
#[must_use]
pub fn signal_route(exec_id: &str, signal_name: &str) -> String {
    format!("{SIGNAL_ROUTE_PREFIX}/{exec_id}/signal/{signal_name}")
}

/// Recover `(exec_id, signal_name)` from a request path produced by
/// [`signal_route`].
#[must_use]
pub fn parse_signal_route(path: &str) -> Option<(&str, &str)> {
    let rest = path.strip_prefix(SIGNAL_ROUTE_PREFIX)?.strip_prefix('/')?;
    let (exec_id, rest) = rest.split_once("/signal/")?;
    if exec_id.is_empty() || rest.is_empty() || rest.contains('/') {
        return None;
    }
    Some((exec_id, rest))
}

/// Serialize a complete HTTP/1.1 signal request.
#[must_use]
pub fn signal_request_bytes(host: &str, exec_id: &str, signal_name: &str, body: &str) -> Vec<u8> {
    let route = signal_route(exec_id, signal_name);
    format!(
        "POST {route} HTTP/1.1\r\n\
         Host: {host}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         \r\n\
         {body}",
        body.len(),
    )
    .into_bytes()
}

/// A parsed HTTP/1.1 request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedRequest {
    pub method: String,
    pub path: String,
    pub body: String,
}

/// Outcome of parsing bytes read from a socket.
///
/// The distinction is load-bearing. A server that cannot tell "keep reading"
/// from "this will never be valid" waits forever for bytes the peer never
/// sends. The benchmark's client blocks in `read_to_end` with the request
/// already written. So that is a deadlock on both sides, not a slow request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HttpParse {
    /// A complete request.
    Complete(ParsedRequest),
    /// A prefix of a request: read more.
    Incomplete,
    /// Not a request this endpoint can ever serve: answer, do not wait.
    Malformed,
}

/// Largest request this endpoint will buffer before giving up.
///
/// The signal route's requests are a few hundred bytes. Any cap is arbitrary;
/// the point is that an unbounded `Vec` fed by a socket is not a thing a
/// benchmark harness should own.
pub const MAX_REQUEST_BYTES: usize = 64 * 1024;

/// Parse an HTTP/1.1 request out of `buf`.
///
/// Deliberately minimal. This endpoint serves exactly one route with a fixed
/// request shape. So it understands `Content-Length` bodies only: no chunked
/// encoding, no keep-alive pipelining.
#[must_use]
pub fn parse_http_request(buf: &[u8]) -> HttpParse {
    if buf.len() > MAX_REQUEST_BYTES {
        return HttpParse::Malformed;
    }
    // Find the header terminator on the BYTES, so a non-UTF8 body cannot make a
    // perfectly good header block unparseable.
    let Some(split) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        // No terminator yet. Only "more bytes might arrive" if the prefix is
        // still a plausible header block.
        return match std::str::from_utf8(buf) {
            Ok(_) => HttpParse::Incomplete,
            Err(e) if e.error_len().is_none() => HttpParse::Incomplete,
            Err(_) => HttpParse::Malformed,
        };
    };
    let Ok(head) = std::str::from_utf8(&buf[..split]) else {
        return HttpParse::Malformed;
    };
    let body_bytes = &buf[split + 4..];

    let mut lines = head.split("\r\n");
    let Some(request_line) = lines.next() else {
        return HttpParse::Malformed;
    };
    let mut parts = request_line.split(' ');
    let (Some(method), Some(path), Some(_version)) = (parts.next(), parts.next(), parts.next())
    else {
        return HttpParse::Malformed;
    };

    let mut content_length = 0_usize;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            return HttpParse::Malformed;
        };
        if name.eq_ignore_ascii_case("content-length") {
            let Ok(parsed) = value.trim().parse::<usize>() else {
                return HttpParse::Malformed;
            };
            if parsed > MAX_REQUEST_BYTES {
                return HttpParse::Malformed;
            }
            content_length = parsed;
        }
    }
    if body_bytes.len() < content_length {
        return HttpParse::Incomplete;
    }
    // Slice the BYTES and then validate, so a Content-Length that disagrees
    // with the body's UTF-8 boundaries is a 400 rather than a panic.
    let Ok(body) = std::str::from_utf8(&body_bytes[..content_length]) else {
        return HttpParse::Malformed;
    };
    HttpParse::Complete(ParsedRequest {
        method: method.to_owned(),
        path: path.to_owned(),
        body: body.to_owned(),
    })
}

/// Status code of an HTTP/1.1 response.
#[must_use]
pub fn parse_status_code(response: &[u8]) -> Option<u16> {
    let text = std::str::from_utf8(response).ok()?;
    let line = text.split("\r\n").next()?;
    let mut parts = line.split(' ');
    let version = parts.next()?;
    if !version.starts_with("HTTP/") {
        return None;
    }
    parts.next()?.parse().ok()
}

// ── Published baselines ────────────────────────────────────────────────────

/// One published headline number: the pairing `docs/benchmarks.md` renders and
/// `HARVEST_BENCH_CHECK=1` compares a fresh run against.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Baseline {
    pub scenario: BenchScenario,
    pub shards: u32,
    /// Metric key within the scenario (`"workflows_per_sec"`, `"p50_ms"`, ...).
    pub metric: &'static str,
    pub value: f64,
}

/// The numbers published in `docs/benchmarks/results-v<PUBLISHED_RESULTS_VERSION>.md`.
///
/// These are the *headline* metrics only — the ones issue #941's success metric
/// names. The report also prints context metrics: sample counts, achieved pace
/// and the measured window. They are diagnostics, not published claims, so they
/// are absent here.
///
/// `HARVEST_BENCH_CHECK=1` compares a fresh run against these at
/// [`REPRO_TOLERANCE_PCT`]. That is a *report*, never a gate — see the module
/// docs and `benchmarks_docs.rs`.
///
/// **On the p99 entries.** The tail is the least reproducible number on the
/// page. Issue #786 derived why before it gated p50, not p99. A tail measured
/// on a box that also runs the harness partly measures that box's run queue.
/// The p99 entries are published and checked, because #941's success metric
/// names them. But a p99 outside tolerance on a busy machine is expected, not
/// a regression. `docs/benchmarks.md` says so where the numbers appear.
pub const PUBLISHED_BASELINES: &[Baseline] = &[
    Baseline {
        scenario: BenchScenario::Throughput,
        shards: 1,
        metric: "workflows_per_sec",
        value: 52.91,
    },
    Baseline {
        scenario: BenchScenario::Throughput,
        shards: 2,
        metric: "workflows_per_sec",
        value: 48.14,
    },
    Baseline {
        scenario: BenchScenario::Throughput,
        shards: 4,
        metric: "workflows_per_sec",
        value: 50.90,
    },
    Baseline {
        scenario: BenchScenario::DispatchLatency,
        shards: 1,
        metric: "p50_ms",
        value: 6.89,
    },
    Baseline {
        scenario: BenchScenario::DispatchLatency,
        shards: 1,
        metric: "p99_ms",
        value: 12.11,
    },
    Baseline {
        scenario: BenchScenario::DispatchLatency,
        shards: 2,
        metric: "p50_ms",
        value: 10.68,
    },
    Baseline {
        scenario: BenchScenario::DispatchLatency,
        shards: 2,
        metric: "p99_ms",
        value: 22.93,
    },
    Baseline {
        scenario: BenchScenario::DispatchLatency,
        shards: 4,
        metric: "p50_ms",
        value: 25.35,
    },
    Baseline {
        scenario: BenchScenario::DispatchLatency,
        shards: 4,
        metric: "p99_ms",
        value: 49.73,
    },
    Baseline {
        scenario: BenchScenario::SignalRoundtrip,
        shards: 1,
        metric: "p50_ms",
        value: 11.36,
    },
    Baseline {
        scenario: BenchScenario::SignalRoundtrip,
        shards: 1,
        metric: "p99_ms",
        value: 80.38,
    },
    Baseline {
        scenario: BenchScenario::SignalRoundtrip,
        shards: 2,
        metric: "p50_ms",
        value: 15.55,
    },
    Baseline {
        scenario: BenchScenario::SignalRoundtrip,
        shards: 2,
        metric: "p99_ms",
        value: 81.96,
    },
    Baseline {
        scenario: BenchScenario::SignalRoundtrip,
        shards: 4,
        metric: "p50_ms",
        value: 25.69,
    },
    Baseline {
        scenario: BenchScenario::SignalRoundtrip,
        shards: 4,
        metric: "p99_ms",
        value: 85.03,
    },
    Baseline {
        scenario: BenchScenario::ReplayThroughput,
        shards: 1,
        metric: "events_per_sec",
        value: 9_571_608.09,
    },
    Baseline {
        scenario: BenchScenario::ReplayThroughput,
        shards: 2,
        metric: "events_per_sec",
        value: 9_591_638.46,
    },
    Baseline {
        scenario: BenchScenario::ReplayThroughput,
        shards: 4,
        metric: "events_per_sec",
        value: 9_058_597.83,
    },
];

/// Look up a published baseline.
#[must_use]
pub fn baseline_for(scenario: BenchScenario, shards: u32, metric: &str) -> Option<f64> {
    PUBLISHED_BASELINES
        .iter()
        .find(|b| b.scenario == scenario && b.shards == shards && b.metric == metric)
        .map(|b| b.value)
}

// ── Replay history (shared with `benches/replay_bench.rs`, issue #135) ──────

/// Workflow that executes N sequential activities.
pub fn sequential_workflow<'a>(
    ctx: &'a WorkflowContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let n: usize = usize::try_from(input.as_u64().unwrap_or(0)).unwrap_or(0);
        let mut last = Value::Null;
        for i in 0..n {
            let name = format!("activity_{i}");
            last = ctx
                .execute_activity_raw(&name, Value::Null, "default")
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(last)
    })
}

/// Build a synthetic event history with `n` completed activities.
///
/// Shared with `benches/replay_bench.rs` so the replay throughput published by
/// issue #941 and the CPU budget of issue #135 are measured over byte-identical
/// histories.
#[must_use]
pub fn build_history(n: usize) -> (ExecutionId, Vec<WorkflowEvent>) {
    let exec_id = ExecutionId::new();
    let mut events = Vec::with_capacity(n * 2 + 1);

    events.push(WorkflowEvent::WorkflowStarted {
        input: Value::from(n as u64),
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    });

    for i in 0..n {
        let activity_id = ActivityExecId::new();
        events.push(WorkflowEvent::ActivityScheduled {
            activity_id,
            name: format!("activity_{i}"),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        });
        events.push(WorkflowEvent::ActivityCompleted {
            activity_id,
            output: Value::from(i as u64),
        });
    }

    (exec_id, events)
}

/// Iterations of the replay history the measured phase times.
pub const REPLAY_MEASURED_ITERATIONS: usize = 20;
/// Discarded warmup iterations before the measured phase.
pub const REPLAY_WARMUP_ITERATIONS: usize = 5;

/// **Scenario (d).** Replay throughput over the issue #135 history.
///
/// In-memory and shard-invariant by construction: the replayer never opens a
/// connection. So this row doubles as the run's **noise control**. It cannot
/// legitimately move with shard count. Its drift across the three shard counts
/// bounds how loaded the reference box was during the other nine cells.
///
/// It reports the same history #135 budgets (10 001 events, under 200 ms). So
/// the number stays continuous with that budget, not a second replay series.
#[cfg(feature = "testing")]
pub async fn run_replay_throughput(shards: u32) -> ScenarioReport {
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};

    let replayer = WorkflowReplayer::new().register_fn("sequential", sequential_workflow);
    for _ in 0..REPLAY_WARMUP_ITERATIONS {
        let (_exec, events) = build_history(REPLAY_ACTIVITY_COUNT);
        let _ = replayer.replay_from_events(events).await;
    }

    let mut per_iteration_ms = Vec::with_capacity(REPLAY_MEASURED_ITERATIONS);
    let mut replayed_events = Vec::with_capacity(REPLAY_MEASURED_ITERATIONS);
    let mut failed_iterations = 0_usize;
    for _ in 0..REPLAY_MEASURED_ITERATIONS {
        // Build outside the timed region: the published number is replay cost,
        // not history-construction cost.
        let (_exec, events) = build_history(REPLAY_ACTIVITY_COUNT);
        let started = std::time::Instant::now();
        let report = replayer.replay_from_events(events).await;
        per_iteration_ms.push(started.elapsed().as_secs_f64() * 1000.0);
        // The report's own count, not the constant. A replay that ended early
        // returns in nanoseconds; dividing the assumed full history by that
        // time would publish a spectacular throughput for work never done.
        replayed_events.push(report.events_replayed);
        if !matches!(report.status, ReplayStatus::ReplaySucceeded) {
            failed_iterations += 1;
        }
    }
    per_iteration_ms.sort_by(f64::total_cmp);
    // `percentile_ms`'s convention, so the suite has one definition of "median".
    let median_ms = super::claim_bench_support::percentile_ms(&per_iteration_ms, 50.0);
    let min_replayed = replayed_events.iter().copied().min().unwrap_or(0);
    #[allow(
        clippy::cast_precision_loss,
        reason = "the event count is 10 001, far below 2^53"
    )]
    let events = min_replayed as f64;
    let events_per_sec = (median_ms > 0.0).then(|| events / (median_ms / 1000.0));

    let mut unsound = Vec::new();
    if failed_iterations > 0 {
        unsound.push(format!(
            "{failed_iterations} of {REPLAY_MEASURED_ITERATIONS} replay iterations did not \
             report ReplaySucceeded"
        ));
    }
    if min_replayed != REPLAY_EVENT_COUNT {
        unsound.push(format!(
            "an iteration replayed {min_replayed} events, not the {REPLAY_EVENT_COUNT} the \
             issue #135 history contains"
        ));
    }

    let publish = unsound.is_empty();
    ScenarioReport {
        scenario: BenchScenario::ReplayThroughput,
        shards,
        metrics: vec![
            Metric::new(
                "events_per_sec",
                if publish { events_per_sec } else { None },
            ),
            Metric::new("ms_per_history", Some(median_ms)),
        ],
        notes: vec![
            format!(
                "{min_replayed} events replayed ({REPLAY_ACTIVITY_COUNT} activities), median of \
                 {REPLAY_MEASURED_ITERATIONS} iterations after {REPLAY_WARMUP_ITERATIONS} warmup \
                 iterations"
            ),
            "shard-invariant by construction: this row is the run's noise control, not a \
             statement about sharding"
                .to_owned(),
            "the same history `benches/replay_bench.rs` budgets at 200 ms (issue #135)".to_owned(),
        ],
        unsound,
    }
}

// ---------------------------------------------------------------------------
// Cell timeout (issue #1288). Generic over the scenario's own result types, so
// this carries no dependency on the `db` feature or a live database.
// ---------------------------------------------------------------------------

/// Outcome of one benchmark cell after its hard wall-clock ceiling.
#[derive(Debug)]
pub enum CellOutcome<T, E> {
    /// The scenario finished within budget.
    Report(T),
    /// The scenario could not run here. Never a failure.
    Skipped(E),
    /// The scenario's task panicked.
    Panicked(String),
    /// The task did not finish within budget and was aborted.
    TimedOut,
}

/// Await one cell's spawned task under a hard wall-clock ceiling.
///
/// The scenario budget is a *cooperative* deadline: every scenario runner
/// checks it between awaits, but nothing bounds a single await. A wedged
/// database can therefore park a cell forever, with nothing above it to
/// notice (issue #1288). This is the outer stop. Past `budget`, the task is
/// aborted and the cell reports [`CellOutcome::TimedOut`] instead of hanging
/// the whole sweep.
///
/// Aborting does not run the task's remaining code, so a timed-out cell's
/// `ShardCluster::teardown` never runs and its databases are not dropped
/// here. The next run's stale-database sweep reclaims them instead.
pub async fn await_cell<T, E>(
    mut handle: tokio::task::JoinHandle<Result<T, E>>,
    budget: Duration,
) -> CellOutcome<T, E> {
    match tokio::time::timeout(budget, Pin::new(&mut handle)).await {
        Ok(Ok(Ok(report))) => CellOutcome::Report(report),
        Ok(Ok(Err(reason))) => CellOutcome::Skipped(reason),
        Ok(Err(join_err)) => CellOutcome::Panicked(join_err.to_string()),
        Err(_elapsed) => {
            handle.abort();
            // `abort()` only requests cancellation. Join the handle so this
            // function does not return until the task's resources (shard
            // leases, pools) are actually released, not merely asked to be.
            let _ = handle.await;
            CellOutcome::TimedOut
        }
    }
}

/// Counts nested tasks a cell has spawned beyond its own top-level task:
/// worker fleets, a signal server's accept loop, its connection handlers.
///
/// `await_cell` joining a cell's own `JoinHandle` proves that task's frame
/// has dropped. It proves nothing about tasks that frame itself spawned.
/// `Fleet` and `SignalServer` only `abort()` those in `Drop`, since `Drop`
/// cannot `await`. So aborting the outer task does not, by itself, prove an
/// inner worker has actually stopped holding its pooled connection.
/// `TaskCensus` closes that gap. Each nested task holds one [`CensusGuard`]
/// for its whole body. The guard drops, and the count falls, only when the
/// task actually stops, cancellation included.
#[derive(Clone, Default)]
pub struct TaskCensus(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl TaskCensus {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register one nested task's lifetime. Hold the returned guard for that
    /// task's whole body, so it drops only when the task actually stops.
    #[must_use]
    pub fn enter(&self) -> CensusGuard {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        CensusGuard(std::sync::Arc::clone(&self.0))
    }

    /// How many registered tasks have not yet actually stopped.
    #[must_use]
    pub fn outstanding(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Decrements its [`TaskCensus`] on drop: by cooperative completion, by a
/// panic unwinding through it, or by task cancellation dropping it.
pub struct CensusGuard(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl Drop for CensusGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Wait for every task registered against `census` to actually stop.
///
/// Bounded: a task that never releases its guard must not hang the sweep
/// behind it. Call this after a timed-out cell, before the next cell's
/// provisioning sweep runs. Otherwise the sweep can see a nested task's
/// still-open connection, and correctly, but unhelpfully, treat the
/// database as live.
pub async fn wait_for_census_to_clear(census: &TaskCensus, bound: Duration) {
    let deadline = tokio::time::Instant::now() + bound;
    while census.outstanding() > 0 {
        if tokio::time::Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ---------------------------------------------------------------------------
// Pure unit tests. No `#[tokio::test]`, no `block_on`: `ci_run_coverage`
// classifies this file as a harness rather than a suite, and that classification
// must keep holding.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    // Cargo sets `cfg(test)` for bench targets too. A `harness = false` bench
    // has no test harness, so rustc strips every `#[test]` fn from this module
    // in `benches/e2e_bench.rs`. This import is then unused *there*, but used
    // in the `integration` test binary. `claim_bench_support::pure_tests` has
    // the same fix. Scoped to this module so a real unused import elsewhere in
    // the file still warns.
    #![allow(unused_imports)]

    use super::*;

    #[test]
    fn the_commit_probe_is_off_unless_set_to_one() {
        assert!(!commit_probe_enabled(None));
        assert!(!commit_probe_enabled(Some("")));
        assert!(!commit_probe_enabled(Some("0")));
        assert!(commit_probe_enabled(Some("1")));
        assert!(commit_probe_enabled(Some(" 1 ")));
    }

    #[test]
    fn a_claim_loop_override_is_positive_or_the_default() {
        assert_eq!(claim_loops_override(Some("1")), Some(1));
        assert_eq!(claim_loops_override(Some(" 3 ")), Some(3));
        assert_eq!(claim_loops_override(Some("0")), None);
        assert_eq!(claim_loops_override(Some("two")), None);
        assert_eq!(claim_loops_override(None), None);
    }

    #[test]
    fn the_worker_slots_knob_reads_both_kinds_or_keeps_the_default() {
        let default = (MAX_CONCURRENT_WORKFLOWS, MAX_CONCURRENT_ACTIVITIES);
        assert_eq!(worker_slots(None), default);
        assert_eq!(worker_slots(Some("20x50")), (20, 50));
        assert_eq!(worker_slots(Some(" 64 x 128 ")), (64, 128));
        for bad in ["", "20", "20x", "x50", "0x50", "20x0", "axb"] {
            assert_eq!(worker_slots(Some(bad)), default, "{bad}");
        }
    }

    #[test]
    fn the_claim_batch_knob_keeps_one_row_unless_it_names_a_cap_or_the_default() {
        let rows = |raw| claim_batch_override(raw).map(std::num::NonZeroU8::get);
        for one_row in [
            None,
            Some(""),
            Some("0"),
            Some("1"),
            Some("off"),
            Some(" 1 "),
        ] {
            assert_eq!(rows(one_row), None, "{one_row:?} keeps one row per claim");
            assert_eq!(rows_per_claim_label(one_row), "1");
        }
        for typo in ["many", "defualt", "-4", "4 rows", "2.0", "256"] {
            assert_eq!(rows(Some(typo)), None, "a typo keeps one row: {typo}");
        }
        assert_eq!(rows(Some("2")), Some(2));
        assert_eq!(rows(Some("4")), Some(4));
        assert_eq!(rows(Some("8")), Some(8));
        assert_eq!(rows(Some(" 4 ")), Some(4));
        // A cap rounds down to 2, 4 or 8 rows, as the claim does.
        for (cap, label) in [
            ("2", "up to 2"),
            ("3", "up to 2"),
            ("4", "up to 4"),
            ("5", "up to 4"),
            ("6", "up to 4"),
            ("7", "up to 4"),
            ("8", "up to 8"),
            ("9", "up to 8"),
            ("200", "up to 8"),
            ("255", "up to 8"),
        ] {
            assert_eq!(rows_per_claim_label(Some(cap)), label, "a cap of {cap}");
        }

        let worker_default = autumn_harvest::builder::WorkerConfig::default().claim_batch_max;
        assert_eq!(
            worker_default.map(std::num::NonZeroU8::get),
            Some(autumn_harvest::builder::DEFAULT_CLAIM_BATCH_MAX),
            "the worker default claims in batches"
        );
        for word in ["default", " Default ", "DEFAULT"] {
            assert_eq!(claim_batch_override(Some(word)), worker_default, "{word}");
        }
        assert_eq!(
            rows_per_claim_label(Some("default")),
            format!("up to {}", autumn_harvest::builder::DEFAULT_CLAIM_BATCH_MAX)
        );
        assert_eq!(
            rows_per_claim_label(Some("default")),
            "up to 8",
            "the default word reads the default cap of 8"
        );
    }

    #[test]
    fn the_lean_claim_knob_turns_the_lean_claim_off_and_nothing_else() {
        assert!(claim_lean_enabled(None), "unset keeps the default");
        assert!(claim_lean_enabled(Some("")));
        assert!(claim_lean_enabled(Some("1")));
        assert!(claim_lean_enabled(Some("on")));
        assert!(claim_lean_enabled(Some("offf")), "a typo keeps the default");
        assert!(!claim_lean_enabled(Some("0")));
        assert!(!claim_lean_enabled(Some(" 0 ")));
        assert!(!claim_lean_enabled(Some("off")));
        assert!(!claim_lean_enabled(Some(" OFF ")));
    }

    #[test]
    fn the_eager_start_knob_is_off_unless_it_asks_for_it() {
        for on in ["1", " 1 ", "on", " ON "] {
            assert!(eager_start_enabled(Some(on)), "{on}");
        }
        for off in [None, Some(""), Some("0"), Some("off"), Some("onn")] {
            assert!(!eager_start_enabled(off), "{off:?}");
        }
    }

    #[test]
    fn commit_probe_notes_give_percentiles_and_commits_per_workflow() {
        let persist: Vec<f64> = (1..=100).map(|ms| f64::from(ms) / 1e3).collect();
        let claim = [0.002, 0.001, 0.003];
        let notes = commit_probe_notes(&persist, &claim, 25);
        assert_eq!(notes.len(), 2, "{notes:?}");
        assert!(notes[0].contains("100 persists"), "{notes:?}");
        assert!(notes[0].contains("p50 50.00 ms"), "{notes:?}");
        assert!(notes[0].contains("p99 99.00 ms"), "{notes:?}");
        assert!(notes[0].contains("4.00 per workflow"), "{notes:?}");
        assert!(notes[1].contains("3 claim attempts"), "{notes:?}");
        assert!(notes[1].contains("p50 2.00 ms"), "{notes:?}");
        assert!(commit_probe_notes(&[], &[], 0)[0].contains("no samples"));
    }

    /// Issue #2248: the claim note splits the samples by claim kind.
    #[test]
    fn claim_kind_notes_report_each_kind_apart() {
        use autumn_harvest::telemetry::ClaimKind;
        let claims = [
            (ClaimKind::Workflow, 0.004),
            (ClaimKind::Workflow, 0.006),
            (ClaimKind::Activity, 0.002),
            (ClaimKind::Empty, 0.001),
        ];
        let notes = claim_kind_notes(&claims);
        assert_eq!(notes.len(), 3, "kinds with no sample stay out: {notes:?}");
        assert!(notes[0].contains("2 workflow claims"), "{notes:?}");
        assert!(notes[0].contains("mean 5.00 ms"), "{notes:?}");
        assert!(notes[1].contains("1 activity claims"), "{notes:?}");
        assert!(notes[2].contains("1 empty claims"), "{notes:?}");
        assert_eq!(claim_kind_notes(&[]), Vec::<String>::new());
    }

    /// Issue #2248: the phase note gives the mean of each phase per persist
    /// and its share of the mean persist.
    #[test]
    fn persist_phase_notes_give_mean_and_share() {
        use autumn_harvest::telemetry::PersistPhase;
        let phases: Vec<(PersistPhase, f64)> = PersistPhase::ALL
            .iter()
            .flat_map(|p| [(*p, 0.001), (*p, 0.003)])
            .collect();
        let notes = persist_phase_notes(&phases);
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert!(notes[0].contains("2 decision persists"), "{notes:?}");
        assert!(notes[0].contains("commit 2.00 ms (16.7%)"), "{notes:?}");
        assert_eq!(persist_phase_notes(&[]), Vec::<String>::new());
    }

    #[test]
    fn a_failed_snapshot_is_not_reported_as_a_leaked_database() {
        let snapshot_only = TeardownReport {
            stats: vec!["throughput-1shards-s0 stats snapshot: timed out".to_string()],
            drops: Vec::new(),
        };
        let notes = teardown_notes(&snapshot_only);
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert!(notes[0].contains("stats snapshot"), "{notes:?}");
        assert!(!notes[0].contains("could not drop"), "{notes:?}");

        let both = TeardownReport {
            stats: vec!["s0: write failed".to_string()],
            drops: vec!["db_1: still present".to_string()],
        };
        let notes = teardown_notes(&both);
        assert_eq!(notes.len(), 2, "one note per failure kind: {notes:?}");
        assert!(notes.iter().any(|n| n.starts_with("could not drop 1")));
        assert!(notes.iter().any(|n| n.contains("stats snapshot")));
        assert_eq!(
            teardown_notes(&TeardownReport::default()),
            Vec::<String>::new()
        );
    }

    #[test]
    fn the_stats_snapshot_is_opt_in() {
        assert_eq!(stats_dir_from(None), None);
        assert_eq!(stats_dir_from(Some("  ")), None);
        assert_eq!(
            stats_dir_from(Some(" /tmp/e2e-stats ")),
            Some(std::path::PathBuf::from("/tmp/e2e-stats"))
        );
    }

    #[test]
    fn a_stats_label_names_the_scenario_the_shard_count_and_the_shard() {
        assert_eq!(
            stats_label(BenchScenario::Throughput, 4, 2),
            "throughput-4shards-s2"
        );
        assert_ne!(
            stats_label(BenchScenario::Throughput, 1, 0),
            stats_label(BenchScenario::DispatchLatency, 1, 0),
            "two scenarios never write to one file"
        );
    }

    #[test]
    fn every_scenario_has_a_stable_distinct_id() {
        let ids: Vec<&str> = BenchScenario::all().iter().map(|s| s.as_str()).collect();
        assert_eq!(ids.len(), 4, "issue #941 AC1 names four scenarios");
        let unique: std::collections::BTreeSet<&&str> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len(), "scenario ids must be distinct");
        for id in &ids {
            assert_ne!(*id, "");
            assert!(
                id.chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
                "{id} must be a snake_case identifier usable as a table key"
            );
        }
    }

    #[test]
    fn only_the_replay_scenario_runs_without_a_database() {
        for scenario in BenchScenario::all() {
            assert_eq!(
                scenario.needs_database(),
                scenario != BenchScenario::ReplayThroughput,
                "{} classified wrongly",
                scenario.as_str()
            );
        }
    }

    #[test]
    fn only_the_latency_scenarios_are_paced() {
        assert!(
            !BenchScenario::Throughput.is_paced(),
            "saturation is the throughput measurement"
        );
        assert!(BenchScenario::DispatchLatency.is_paced());
        assert!(BenchScenario::SignalRoundtrip.is_paced());
        assert!(
            !BenchScenario::ReplayThroughput.is_paced(),
            "replay drives no queue"
        );
    }

    #[test]
    fn the_shard_matrix_is_the_one_the_issue_asks_for() {
        assert_eq!(SHARD_COUNTS, [1, 2, 4], "issue #941 AC2");
    }

    #[test]
    fn warmup_batch_is_a_fifth_and_never_zero_for_a_nonempty_batch() {
        assert_eq!(warmup_batch_for(0), 0, "nothing to warm up");
        assert_eq!(warmup_batch_for(1), 1, "a tiny batch still gets a warmup");
        assert_eq!(warmup_batch_for(1000), 200);
        assert_eq!(warmup_batch_for(999), 199);
    }

    #[test]
    fn measured_window_excludes_the_warmup_batch() {
        // The guard against R2: a throughput window that swallowed worker
        // startup would inflate nothing and deflate everything.
        let measured = 1000;
        let warmup = warmup_batch_for(measured);
        assert!(
            warmup > 0,
            "a measured batch must be preceded by a warmup batch"
        );
        assert!(
            warmup < measured,
            "the warmup batch must be smaller than the batch it warms up for"
        );
    }

    #[test]
    fn sample_warmup_drops_the_leading_tenth() {
        let samples: Vec<f64> = (0..100).map(f64::from).collect();
        let kept = measured_samples(&samples);
        assert_eq!(kept.len(), 90);
        assert!(
            (kept[0] - 10.0).abs() < f64::EPSILON,
            "the leading tenth must be the part dropped"
        );
    }

    #[test]
    fn sample_warmup_never_discards_every_sample() {
        for n in 0..SAMPLE_WARMUP_DIVISOR {
            #[allow(
                clippy::cast_precision_loss,
                reason = "loop bound is SAMPLE_WARMUP_DIVISOR, a single digit"
            )]
            let samples: Vec<f64> = (0..n).map(|i| i as f64).collect();
            assert_eq!(
                measured_samples(&samples).len(),
                n,
                "a sample set smaller than the divisor must survive intact"
            );
        }
    }

    #[test]
    fn throughput_is_none_for_a_degenerate_window() {
        assert_eq!(throughput_per_sec(0, Duration::from_secs(1)), None);
        assert_eq!(throughput_per_sec(10, Duration::ZERO), None);
    }

    #[test]
    fn throughput_is_completions_over_seconds() {
        let got = throughput_per_sec(500, Duration::from_secs(2)).expect("sound window");
        assert!((got - 250.0).abs() < 1e-9, "got {got}");
    }

    #[test]
    fn stats_below_the_minimum_sample_count_are_unsound() {
        let reasons = latency_soundness(MIN_LATENCY_SAMPLES - 1, 0, 0);
        assert!(
            !reasons.is_empty(),
            "a thin sample set must not be published"
        );
        assert!(
            reasons
                .iter()
                .any(|r| r.contains(&MIN_LATENCY_SAMPLES.to_string())),
            "the reason must name the bar it missed: {reasons:?}"
        );
        assert_eq!(
            latency_soundness(MIN_LATENCY_SAMPLES, 0, 0),
            [] as [std::string::String; 0]
        );
    }

    #[test]
    fn negative_dispatch_samples_are_reported_not_clamped() {
        // Only clock skew can produce one, so its presence is exactly the
        // signal a reader needs (R6).
        let reasons = latency_soundness(MIN_LATENCY_SAMPLES, 3, 0);
        assert!(
            reasons.iter().any(|r| r.contains("negative")),
            "negative samples must be named: {reasons:?}"
        );
    }

    #[test]
    fn missing_created_at_timestamps_are_reported() {
        let reasons = latency_soundness(MIN_LATENCY_SAMPLES, 0, 7);
        assert!(
            reasons.iter().any(|r| r.contains("created_at")),
            "a task row with no created_at yields no sample and must be named: {reasons:?}"
        );
    }

    #[test]
    fn an_incomplete_drain_is_reported_as_truncated() {
        let reasons = throughput_soundness(1000, 900, &[900]);
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("900") && r.contains("1000")),
            "the shortfall must be printed, not averaged away: {reasons:?}"
        );
    }

    #[test]
    fn a_shard_with_no_completions_marks_the_run_unsound() {
        let reasons = throughput_soundness(1000, 1000, &[500, 500, 0, 0]);
        assert!(
            reasons.iter().any(|r| r.contains("shard")),
            "a shard that drained nothing cannot be published as part of a 4-shard number: {reasons:?}"
        );
        assert_eq!(
            throughput_soundness(1000, 1000, &[250, 250, 250, 250]),
            [] as [std::string::String; 0]
        );
    }

    #[test]
    fn a_thin_throughput_run_is_unsound() {
        let n = MIN_THROUGHPUT_COMPLETIONS - 1;
        let reasons = throughput_soundness(n, n, &[n as u64]);
        assert!(!reasons.is_empty(), "too few completions to publish a rate");
    }

    #[test]
    fn pacing_shortfall_marks_the_scenario_saturated() {
        assert_eq!(pacing_verdict(100.0, 100.0), Pacing::Held);
        assert_eq!(
            pacing_verdict(100.0, 90.0),
            Pacing::Held,
            "exactly at the ratio holds"
        );
        assert_eq!(pacing_verdict(100.0, 89.0), Pacing::Saturated);
        assert_eq!(
            pacing_verdict(0.0, 0.0),
            Pacing::Saturated,
            "a target of zero cannot be held; refuse rather than divide by zero"
        );
    }

    #[test]
    fn pacing_must_hold_on_every_shard_not_merely_in_aggregate() {
        assert_eq!(
            per_shard_pacing_verdict(8.0, &[8.0, 8.0, 8.0, 8.0]),
            Pacing::Held
        );
        // The regression from PR #1282. A sender drives one shard at 4x the
        // per-shard target while the rest idle. It hits the aggregate target
        // exactly. An aggregate check passes it and publishes a saturated
        // single shard's percentiles.
        assert_eq!(
            per_shard_pacing_verdict(8.0, &[32.0, 0.0, 0.0, 0.0]),
            Pacing::Saturated,
            "one shard carrying the whole aggregate is not the documented load shape"
        );
        assert_eq!(
            per_shard_pacing_verdict(8.0, &[8.0, 8.0, 8.0, 6.0]),
            Pacing::Saturated,
            "the weakest shard decides"
        );
        assert_eq!(per_shard_pacing_verdict(8.0, &[]), Pacing::Saturated);
    }

    #[test]
    fn reproduction_verdict_uses_the_published_tolerance() {
        assert_eq!(
            repro_verdict(100.0, 100.0, REPRO_TOLERANCE_PCT),
            ReproVerdict::Within
        );
        assert_eq!(
            repro_verdict(115.0, 100.0, REPRO_TOLERANCE_PCT),
            ReproVerdict::Within
        );
        assert_eq!(
            repro_verdict(85.0, 100.0, REPRO_TOLERANCE_PCT),
            ReproVerdict::Within
        );
        assert_eq!(
            repro_verdict(115.1, 100.0, REPRO_TOLERANCE_PCT),
            ReproVerdict::Outside
        );
        assert_eq!(
            repro_verdict(84.9, 100.0, REPRO_TOLERANCE_PCT),
            ReproVerdict::Outside
        );
    }

    #[test]
    fn relative_error_is_signed_and_guards_a_zero_baseline() {
        let err = relative_error_pct(110.0, 100.0).expect("finite");
        assert!((err - 10.0).abs() < 1e-9, "got {err}");
        let err = relative_error_pct(90.0, 100.0).expect("finite");
        assert!((err + 10.0).abs() < 1e-9, "got {err}");
        assert_eq!(relative_error_pct(1.0, 0.0), None);
    }

    #[test]
    fn steady_state_rate_uses_the_middle_half_of_the_drain() {
        // A drain that ramps up, holds 100/s, then trails off. The middle half
        // is the held rate; a whole-drain rate would be dragged down by both
        // tails.
        let mut completions = Vec::new();
        let mut t = 0.0_f64;
        for _ in 0..200 {
            t += 0.05; // 20/s ramp-up
            completions.push(t);
        }
        for _ in 0..400 {
            t += 0.01; // 100/s sustained
            completions.push(t);
        }
        for _ in 0..200 {
            t += 0.05; // 20/s drain-down
            completions.push(t);
        }
        let rate = steady_state_throughput(&completions).expect("sound population");
        assert!(
            (rate - 100.0).abs() < 1.0,
            "middle-half rate should recover the sustained 100/s, got {rate}"
        );
    }

    #[test]
    fn steady_state_rate_refuses_a_thin_or_degenerate_population() {
        #[allow(
            clippy::cast_precision_loss,
            reason = "loop bound is MIN_THROUGHPUT_COMPLETIONS, a few hundred"
        )]
        let thin: Vec<f64> = (0..MIN_THROUGHPUT_COMPLETIONS - 1)
            .map(|i| i as f64 * 0.01)
            .collect();
        assert_eq!(steady_state_throughput(&thin), None, "too few completions");

        let flat = vec![1.0_f64; MIN_THROUGHPUT_COMPLETIONS * 2];
        assert_eq!(
            steady_state_throughput(&flat),
            None,
            "a zero-length window has no rate"
        );
    }

    #[test]
    fn the_steady_state_window_is_the_middle_half() {
        let completions: Vec<f64> = (0..400).map(|i| f64::from(i) * 0.01).collect();
        let (lo, hi) = steady_state_window(&completions).expect("sound population");
        assert!(
            (lo - 1.0).abs() < 1e-9,
            "25th percentile completion, got {lo}"
        );
        assert!(
            (hi - 3.0).abs() < 1e-9,
            "75th percentile completion, got {hi}"
        );
    }

    #[test]
    fn a_feeder_bound_run_is_not_published_as_an_engine_number() {
        assert!(
            inflight_soundness(32, Some(32.0)).is_empty(),
            "a fully-held population is engine-bound"
        );
        assert!(
            inflight_soundness(32, Some(28.8)).is_empty(),
            "exactly at the hold ratio still counts as held"
        );
        let reasons = inflight_soundness(32, Some(12.0));
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("12.0") && r.contains("32")),
            "a feeder-bound run must name both the achieved and the target population: \
             {reasons:?}"
        );
        assert!(
            !inflight_soundness(32, None).is_empty(),
            "no observations at all is not evidence of an engine-bound run"
        );
    }

    #[test]
    fn mean_inflight_is_the_arithmetic_mean_and_guards_an_empty_sample() {
        assert_eq!(mean_inflight(&[]), None);
        let mean = mean_inflight(&[10, 20, 30]).expect("non-empty");
        assert!((mean - 20.0).abs() < 1e-9, "got {mean}");
    }

    #[test]
    fn an_absent_filter_selects_the_whole_published_matrix() {
        assert_eq!(selected_scenarios(None), BenchScenario::all().to_vec());
        assert_eq!(
            selected_scenarios(Some("  ")),
            BenchScenario::all().to_vec()
        );
        assert_eq!(selected_shard_counts(None), SHARD_COUNTS.to_vec());
    }

    #[test]
    fn a_filter_selects_in_published_order_not_the_order_it_was_typed() {
        let picked = selected_scenarios(Some("signal_roundtrip,throughput"));
        assert_eq!(
            picked,
            vec![BenchScenario::Throughput, BenchScenario::SignalRoundtrip],
            "a partial run must still read in the published order"
        );
        assert_eq!(selected_shard_counts(Some("4,1")), vec![1, 4]);
    }

    #[test]
    fn an_unknown_filter_entry_is_named_rather_than_silently_dropped() {
        assert_eq!(
            unknown_scenario_ids(Some("throughput,typo")),
            vec!["typo".to_owned()]
        );
        assert_eq!(
            unknown_scenario_ids(Some("throughput")),
            [] as [std::string::String; 0]
        );
        assert_eq!(unknown_scenario_ids(None), [] as [std::string::String; 0]);

        // Shard counts get the same treatment. `1,3` used to run only the
        // 1-shard cells and appear to accept the whole request. `3` ran
        // nothing and then blamed a missing Postgres. Such a reproduction
        // appears to succeed and does not.
        assert_eq!(unknown_shard_counts(Some("1,3")), vec!["3".to_owned()]);
        assert_eq!(
            unknown_shard_counts(Some("2,banana")),
            vec!["banana".to_owned()]
        );
        assert_eq!(
            unknown_shard_counts(Some("1,2,4")),
            [] as [std::string::String; 0]
        );
        assert_eq!(unknown_shard_counts(None), [] as [std::string::String; 0]);
        assert_eq!(
            selected_shard_counts(Some("3")),
            Vec::<u32>::new(),
            "a shard count the matrix does not publish selects nothing"
        );
    }

    #[test]
    fn a_malformed_load_override_falls_back_rather_than_failing() {
        assert_eq!(positive_override(None, 32), 32);
        assert_eq!(positive_override(Some("128"), 32), 128);
        assert_eq!(positive_override(Some(" 64 "), 32), 64);
        assert_eq!(
            positive_override(Some("0"), 32),
            32,
            "zero in flight is not a load level"
        );
        assert_eq!(positive_override(Some("-8"), 32), 32);
        assert_eq!(positive_override(Some("lots"), 32), 32);
    }

    #[test]
    fn a_drifting_or_large_clock_offset_voids_a_dispatch_cell() {
        // Tens of microseconds against a ~38 ms p50: the single-host case.
        assert!(
            clock_offset_soundness(&[0.033], &[0.041], 37.78).is_empty(),
            "a sub-millisecond offset must not void a tens-of-milliseconds measurement"
        );
        // A 30 ms skew against a 37.78 ms p50 is most of the number.
        let reasons = clock_offset_soundness(&[30.0], &[30.0], 37.78);
        assert!(
            reasons.iter().any(|r| r.contains("30.000")),
            "a large offset must be named, not printed helpfully beside a published number: \
             {reasons:?}"
        );
        // Same magnitude either way: a database clock that runs ahead
        // understates the latency just as badly.
        assert_ne!(
            clock_offset_soundness(&[-30.0], &[-30.0], 37.78),
            [] as [std::string::String; 0]
        );
        // Small at both ends but drifting across the window.
        let reasons = clock_offset_soundness(&[0.0], &[5.0], 37.78);
        assert!(
            reasons.iter().any(|r| r.contains("drifted")),
            "drift across the window contaminates samples unevenly: {reasons:?}"
        );
    }

    #[test]
    fn a_dispatch_population_far_below_what_ran_is_unsound() {
        assert_eq!(
            dispatch_population_soundness(1200, 1200, 0, 0),
            [] as [std::string::String; 0]
        );
        assert!(
            dispatch_population_soundness(1200, 1080, 0, 0).is_empty(),
            "the leading-tenth warmup discard must not itself trip the coverage floor"
        );
        let reasons = dispatch_population_soundness(4800, 250, 0, 0);
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("250") && r.contains("4800")),
            "250 samples out of 4800 dispatches must not publish a percentile: {reasons:?}"
        );
        assert!(
            !dispatch_population_soundness(1200, 1200, 1, 0).is_empty(),
            "a re-dispatched row makes a re-delivery delay look like dispatch latency"
        );
        assert_ne!(
            dispatch_population_soundness(1200, 1200, 0, 1),
            [] as [std::string::String; 0]
        );
    }

    #[test]
    fn a_warmup_that_did_not_drain_is_unsound() {
        assert_eq!(
            warmup_soundness("throughput", 240, &[240]),
            [] as [std::string::String; 0]
        );
        assert_eq!(
            warmup_soundness("throughput", 240, &[120, 120]),
            [] as [std::string::String; 0]
        );
        let reasons = warmup_soundness("throughput", 240, &[100]);
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("100") && r.contains("240")),
            "an undrained warmup is background load inside the measured window: {reasons:?}"
        );
    }

    #[test]
    fn the_replay_control_reports_its_spread_across_a_sweep() {
        // Nothing else in the report compares the replay cells against each
        // other, and each on its own always looks fine.
        assert_eq!(replay_control_drift_pct(&[]), None);
        assert_eq!(replay_control_drift_pct(&[1.0]), None);
        let drift = replay_control_drift_pct(&[9_960_371.64, 9_657_651.19, 9_096_540.11])
            .expect("three readings");
        assert!(
            (drift - 8.67).abs() < 0.05,
            "the reference sweep drifted ~8.7%, got {drift}"
        );
        assert!(replay_control_drift_pct(&[100.0, 100.0]).expect("two readings") < 1e-9);
    }

    #[test]
    fn a_single_feeder_bound_shard_cannot_hide_behind_its_peers() {
        // The regression this exists to catch (PR #1282): 32/32/32/28 averages
        // 31 against a floor of 28.8, so a flattened mean passes. But the
        // starved shard is the one bounding the aggregate rate the cell
        // publishes.
        let flattened = mean_inflight(&[32, 32, 32, 28]).expect("non-empty");
        assert!(
            inflight_soundness(32, Some(flattened)).is_empty(),
            "the aggregate mean is what used to pass ({flattened:.1})"
        );
        let reasons =
            per_shard_inflight_soundness(32, &[Some(32.0), Some(32.0), Some(32.0), Some(28.0)]);
        assert!(
            reasons.iter().any(|r| r.starts_with("shard 3:")),
            "the starved shard must be named: {reasons:?}"
        );
        assert!(
            per_shard_inflight_soundness(32, &[Some(32.0), Some(31.0)]).is_empty(),
            "every shard within the hold ratio publishes"
        );
        assert_ne!(
            per_shard_inflight_soundness(32, &[]),
            [] as [std::string::String; 0]
        );
        assert!(
            !per_shard_inflight_soundness(32, &[Some(32.0), None]).is_empty(),
            "a shard that collected nothing is not evidence of an engine-bound run"
        );
    }

    #[test]
    fn the_steady_state_slice_is_the_same_window_the_rate_uses() {
        let samples: Vec<usize> = (0..400).collect();
        let slice = steady_state_slice(&samples);
        assert_eq!(slice.len(), 200);
        assert_eq!(slice[0], 100, "starts at the 25th percentile observation");
        assert_eq!(slice[slice.len() - 1], 299);
        // A short series survives intact rather than becoming empty.
        assert_eq!(steady_state_slice(&[1_usize, 2, 3]).len(), 3);
        assert_eq!(steady_state_slice::<usize>(&[]).len(), 0);
    }

    #[test]
    fn a_drain_down_tail_no_longer_voids_a_sound_short_run() {
        // The regression this slice prevents. A 400-completion run at 128 in
        // flight spends ~32% of its loop draining down. So a whole-loop mean
        // falls under the 90% floor, but the measured window stayed full.
        let mut whole_loop: Vec<usize> = vec![128; 68];
        whole_loop.extend((0..32).rev().map(|i| i * 4));
        let whole_mean = mean_inflight(&whole_loop).expect("non-empty");
        assert!(
            !inflight_soundness(128, Some(whole_mean)).is_empty(),
            "the whole-loop mean is what used to fire the gate ({whole_mean:.1})"
        );
        let windowed = mean_inflight(steady_state_slice(&whole_loop)).expect("non-empty");
        assert!(
            inflight_soundness(128, Some(windowed)).is_empty(),
            "the measured window was fully populated; it must publish ({windowed:.1})"
        );
    }

    #[test]
    fn a_missing_metric_renders_as_not_available() {
        assert_eq!(render_value(None), "n/a");
        assert_eq!(render_value(Some(12.345)), "12.35");
    }

    #[test]
    fn the_matrix_marks_an_unsound_cell() {
        let sound = ScenarioReport {
            scenario: BenchScenario::Throughput,
            shards: 1,
            metrics: vec![Metric::new("workflows_per_sec", Some(42.0))],
            notes: vec![],
            unsound: vec![],
        };
        let unsound = ScenarioReport {
            scenario: BenchScenario::Throughput,
            shards: 4,
            metrics: vec![Metric::new("workflows_per_sec", None)],
            notes: vec![],
            unsound: vec!["shard 3 completed nothing".to_owned()],
        };
        let table = render_matrix(&[sound, unsound]);
        assert!(table.contains("| `throughput` | 1 | `workflows_per_sec` | 42.00 | yes |"));
        assert!(
            table.contains("| `throughput` | 4 | `workflows_per_sec` | n/a | **no** |"),
            "an unsound cell must be visibly marked, not silently blank:\n{table}"
        );
    }

    #[test]
    fn the_signal_route_matches_the_plugin_route_shape() {
        let route = signal_route("abc-123", "bench_signal");
        assert_eq!(route, "/api/harvest/workflows/abc-123/signal/bench_signal");
        assert_eq!(
            parse_signal_route(&route),
            Some(("abc-123", "bench_signal")),
            "the server must recover exactly what the client sent"
        );
        assert_eq!(parse_signal_route("/api/harvest/workflows/abc-123"), None);
        assert_eq!(parse_signal_route("/nope"), None);
    }

    #[test]
    fn a_signal_request_round_trips_through_the_framing() {
        let bytes = signal_request_bytes("127.0.0.1:9000", "abc-123", "bench_signal", "{\"n\":1}");
        let HttpParse::Complete(parsed) = parse_http_request(&bytes) else {
            panic!("a complete request must parse");
        };
        assert_eq!(parsed.method, "POST");
        assert_eq!(
            parsed.path,
            "/api/harvest/workflows/abc-123/signal/bench_signal"
        );
        assert_eq!(parsed.body, "{\"n\":1}");
    }

    #[test]
    fn a_partial_request_parses_as_incomplete_rather_than_malformed() {
        let bytes = signal_request_bytes("h", "abc-123", "bench_signal", "{\"n\":1}");
        for cut in [1, bytes.len() / 2, bytes.len() - 1] {
            assert_eq!(
                parse_http_request(&bytes[..cut]),
                HttpParse::Incomplete,
                "a short read must be reported as incomplete, not parsed and not rejected"
            );
        }
        assert!(matches!(parse_http_request(&bytes), HttpParse::Complete(_)));
    }

    #[test]
    fn a_permanently_malformed_request_is_rejected_rather_than_waited_on() {
        // None of these can become valid by reading more bytes. As
        // `Incomplete`, they would park the server until the peer gave up. The
        // benchmark's own client never gives up. So both ends would deadlock
        // and burn the scenario budget.
        for (label, raw) in [
            (
                "a header line with no colon",
                b"POST / HTTP/1.1\r\nbroken\r\n\r\n".to_vec(),
            ),
            (
                "a non-numeric Content-Length",
                b"POST / HTTP/1.1\r\nContent-Length: lots\r\n\r\n".to_vec(),
            ),
            (
                "a Content-Length past the cap",
                format!(
                    "POST / HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
                    MAX_REQUEST_BYTES + 1
                )
                .into_bytes(),
            ),
            ("a request line with no version", b"POST /\r\n\r\n".to_vec()),
            (
                "invalid UTF-8 in the header block",
                b"POST /\xff\xfe HTTP/1.1\r\n\r\n".to_vec(),
            ),
        ] {
            assert_eq!(
                parse_http_request(&raw),
                HttpParse::Malformed,
                "{label} must be rejected, not waited on"
            );
        }
    }

    #[test]
    fn a_content_length_that_splits_a_character_is_rejected_not_panicked_on() {
        // The body is one 2-byte character; the declared length cuts it in half.
        // Slicing a `&str` there would panic inside the server's connection task.
        let raw = "POST /p HTTP/1.1\r\nContent-Length: 1\r\n\r\n\u{e9}"
            .as_bytes()
            .to_vec();
        assert_eq!(parse_http_request(&raw), HttpParse::Malformed);
    }

    #[test]
    fn an_oversized_buffer_is_rejected_rather_than_accumulated() {
        let raw = vec![b'x'; MAX_REQUEST_BYTES + 1];
        assert_eq!(parse_http_request(&raw), HttpParse::Malformed);
    }

    #[test]
    fn response_status_is_parsed_from_the_status_line() {
        assert_eq!(parse_status_code(b"HTTP/1.1 200 OK\r\n\r\n"), Some(200));
        assert_eq!(
            parse_status_code(b"HTTP/1.1 404 Not Found\r\n\r\n"),
            Some(404)
        );
        assert_eq!(parse_status_code(b"garbage"), None);
    }

    #[test]
    fn replay_history_shape_matches_the_issue_135_contract() {
        let (_exec, events) = build_history(REPLAY_ACTIVITY_COUNT);
        assert_eq!(
            events.len(),
            REPLAY_EVENT_COUNT,
            "issue #135 budgets a 10 000-event history; 5 000 activities is 10 001 events"
        );
        assert!(matches!(events[0], WorkflowEvent::WorkflowStarted { .. }));
        assert!(matches!(events[1], WorkflowEvent::ActivityScheduled { .. }));
        assert!(matches!(events[2], WorkflowEvent::ActivityCompleted { .. }));
    }

    #[test]
    fn the_canonical_workflow_has_exactly_three_activities() {
        assert_eq!(BENCH_ACTIVITIES.len(), 3, "issue #941 AC1a");
        let unique: std::collections::BTreeSet<&&str> = BENCH_ACTIVITIES.iter().collect();
        assert_eq!(unique.len(), 3, "activity names must be distinct");
    }

    #[test]
    fn every_headline_has_a_published_baseline_at_every_shard_count() {
        for scenario in BenchScenario::all() {
            for shards in SHARD_COUNTS {
                let metrics = PUBLISHED_BASELINES
                    .iter()
                    .filter(|b| b.scenario == scenario && b.shards == shards)
                    .count();
                assert!(
                    metrics > 0,
                    "no published baseline for {} at {shards} shards — issue #941 \
                     publishes every scenario at every shard count",
                    scenario.as_str()
                );
            }
        }
    }

    #[test]
    fn every_published_baseline_is_a_usable_positive_number() {
        for b in PUBLISHED_BASELINES {
            assert!(
                b.value.is_finite() && b.value > 0.0,
                "{}/{} shards/{} published as {}",
                b.scenario.as_str(),
                b.shards,
                b.metric,
                b.value
            );
            assert_eq!(
                baseline_for(b.scenario, b.shards, b.metric),
                Some(b.value),
                "lookup must find every table entry"
            );
        }
        assert_eq!(
            baseline_for(BenchScenario::Throughput, 3, "workflows_per_sec"),
            None
        );
    }

    #[test]
    fn baseline_entries_are_unique() {
        let mut seen = std::collections::BTreeSet::new();
        for b in PUBLISHED_BASELINES {
            assert!(
                seen.insert((b.scenario.as_str(), b.shards, b.metric)),
                "duplicate baseline for {}/{}/{}",
                b.scenario.as_str(),
                b.shards,
                b.metric
            );
        }
    }

    // ── Stale-database sweep name shape (issue #1288) ──────────────────────

    use super::super::claim_bench_support::SweepStep;

    #[test]
    fn e2e_sweep_step_accepts_a_freshly_minted_name() {
        let minted = format!("{E2E_DB_PREFIX}0123456789abcdef_7_s2");
        assert_eq!(sweep_step(&minted), SweepStep::AskServer, "{minted}");
    }

    #[test]
    fn e2e_sweep_step_leaves_names_we_did_not_mint_alone() {
        for name in [
            "harvest_claim_bench_1_0123456789abcdef_0",
            "harvest_e2e_0123456789ABCDEF_7_s2",
            "harvest_e2e_0123456789abcdef_7",
            "harvest_e2e_0123456789abcdef_7_2",
            "harvest_e2e_0123456789abcdef_7_s2_extra",
            "harvest_e2e_0123456789abcdef_-1_s2",
            "harvest_e2e_0123456789abcdef_7_s-1",
            "harvest_e2e_short_7_s2",
            "postgres",
            "",
        ] {
            assert_eq!(sweep_step(name), SweepStep::Skip, "{name}");
        }
    }

    #[test]
    fn a_url_host_is_parsed_without_credentials_or_port() {
        assert_eq!(
            database_host("postgres://u:p@DB-1.example:5432/postgres"),
            "db-1.example"
        );
        assert_eq!(
            database_host("postgresql://db2/postgres?sslmode=disable"),
            "db2"
        );
        assert_eq!(database_host("postgres://u@[::1]:55432/x"), "[::1]");
        assert_eq!(database_host("postgres:///postgres"), "localhost");
        assert_eq!(database_host("postgres://u:p@:5432/x"), "localhost");
    }

    #[test]
    fn shards_on_one_host_share_it_and_say_so() {
        let layout = host_layout([
            "postgres://u:p@localhost:55432/a",
            "postgres://u:p@localhost:55433/b",
        ]);
        assert_eq!(layout.shards, 2);
        assert_eq!(layout.hosts, vec!["localhost".to_owned()]);
        assert!(layout.loopback);
        assert!(layout.shares_a_host());
        let note = layout.note();
        assert!(note.contains("not a scaling result"), "{note}");
        assert!(note.contains("bench host"), "{note}");
    }

    #[test]
    fn shards_on_distinct_hosts_do_not_share_one() {
        let layout = host_layout(["postgres://a.db/x", "postgres://b.db/x"]);
        assert!(!layout.shares_a_host());
        assert!(!layout.loopback);
        assert!(!layout.note().contains("not a scaling result"));
    }

    #[test]
    fn every_spelling_of_the_bench_host_is_one_host() {
        let layout = host_layout([
            "postgres://localhost:55432/a",
            "postgres://127.0.0.1:55433/b",
            "postgres://[::1]:55434/c",
        ]);
        assert_eq!(layout.hosts, vec!["localhost".to_owned()]);
        assert!(layout.shares_a_host());
    }

    #[test]
    fn one_shard_never_shares_a_host() {
        let layout = host_layout(["postgres://127.0.0.1:5432/x"]);
        assert!(!layout.shares_a_host());
        assert!(layout.loopback, "127.0.0.1 is the bench host");
    }
}

// ---------------------------------------------------------------------------
// DB-backed section — requires the `db` feature and a reachable Postgres.
//
// No CI suite runs anything in here: no manifest row runs an end-to-end
// scenario. Issue #941 puts CI-gated end-to-end budgets out of scope, and
// `benchmarks_docs.rs` asserts the absence. `benches/e2e_bench.rs` drives it,
// and `cargo xtask bench run` invokes that bench.
// ---------------------------------------------------------------------------

#[cfg(feature = "db")]
pub mod db {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex, OnceLock, PoisonError};
    use std::time::Instant;

    use diesel::QueryableByName;
    use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
    use jiff::Timestamp;
    use testcontainers::ContainerAsync;
    use testcontainers::ImageExt;
    use testcontainers_modules::postgres::Postgres;
    use testcontainers_modules::testcontainers::runners::AsyncRunner;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use uuid::Uuid;

    use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
    use autumn_harvest::shard::{ShardRouter, ShardedDbPool};
    use autumn_harvest::telemetry::{
        ClaimKind, DbOp, MetricsRecorder, NoOpMetrics, PersistPhase, ResidentOutcome,
        TelemetryConfig,
    };
    use autumn_harvest::types::{ExecutionId, ShardId};
    use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
    use autumn_harvest::{
        ActivityContext, StartWorkflowParams, WorkerConfig, WorkflowContext, signal,
        start_or_load_workflow_execution,
    };

    use super::super::claim_bench_support::LatencyStats;
    use super::super::pg_stats_snapshot::ResetOutcome;
    use super::{
        BENCH_ACTIVITIES, BENCH_NOOP_WORKFLOW, BENCH_QUEUE, BENCH_SIGNAL, BENCH_SIGNAL_WORKFLOW,
        BENCH_WORKFLOW, BenchScenario, DISPATCH_WORKFLOWS_PER_SHARD, FEEDER_CONNECTIONS_PER_SHARD,
        Metric, PACED_STARTS_PER_SEC_PER_SHARD, POLL_INTERVAL_MS, POOL_SIZE_PER_SHARD, Pacing,
        SCENARIO_BUDGET_SECS, SHARD_URLS_ENV_VAR, SIGNAL_PARK_SETTLE, SIGNAL_SOCKET_TIMEOUT,
        SIGNAL_WORKFLOWS_PER_SHARD, STATS_DIR_ENV_VAR, ScenarioReport, TeardownReport,
        WORKERS_PER_SHARD, clock_offset_soundness, dispatch_population_soundness,
        latency_soundness, mean_inflight, measured_samples, pacing_verdict,
        per_shard_inflight_soundness, per_shard_pacing_verdict, stats_dir_from, stats_label,
        steady_state_slice, steady_state_throughput, steady_state_window, sweep_step,
        teardown_notes, throughput_soundness, warmup_batch_for, warmup_soundness,
    };

    // ── Skip / provisioning ───────────────────────────────────────────────

    /// Why the suite could not run here. Printed; never a failure.
    #[derive(Debug)]
    pub struct SkipReason(pub String);

    impl std::fmt::Display for SkipReason {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }

    /// How the shard set was provisioned. This changes what a shard-count sweep
    /// *means*, so it is reported with the numbers rather than assumed.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Topology {
        /// One independent Postgres server per shard — the committed compose
        /// topology, and the shape Harvest's shard model describes.
        IndependentServers,
        /// One server, one database per shard. Cheap, but every "shard" then
        /// contends for the same buffer cache, WAL writer and CPU. So a
        /// shard-count sweep taken this way is not a scale-out measurement.
        SharedServer,
    }

    impl Topology {
        #[must_use]
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::IndependentServers => "independent-servers",
                Self::SharedServer => "shared-server",
            }
        }
    }

    /// A provisioned shard set: one fresh, uniquely-named database per shard.
    pub struct ShardCluster {
        pub urls: BTreeMap<ShardId, String>,
        pub topology: Topology,
        /// `(admin URL, database name)` per shard, so [`Self::teardown`] can
        /// drop what this run created.
        created: Vec<(String, String)>,
        _container: Option<ContainerAsync<Postgres>>,
        /// Idle connections held for the cluster's lifetime, so a concurrent
        /// run on a shared server can see the databases are in use. Same
        /// rationale as the claim harness's lease.
        leases: BTreeMap<ShardId, AsyncPgConnection>,
        /// Shards whose setup-counter reset failed, in full or in part. A
        /// view that was not reset holds the setup too, so teardown leaves it
        /// out and reports why.
        reset_failures: BTreeMap<ShardId, ResetOutcome>,
    }

    static DB_SEQ: AtomicU64 = AtomicU64::new(0);

    /// Run-unique token mixed into every database name, so two runs (even on
    /// two hosts against one server) cannot collide.
    fn run_token() -> &'static str {
        super::super::claim_bench_support::db::run_token()
    }

    /// Swap the database component of a Postgres URL.
    ///
    /// Delegates to the sibling harness's helper, not a local `rfind('/')`.
    /// That shortcut panics on a libpq keyword/value DSN such as
    /// `host=h port=5432 dbname=postgres`, a legal value for
    /// `HARVEST_TEST_DATABASE_URL`. It also corrupts a URL with no path:
    /// `postgres://host:5432` becomes `postgres://<db_name>`. One definition
    /// serves both benchmark harnesses.
    fn replace_database(url: &str, db_name: &str) -> Result<String, SkipReason> {
        super::super::claim_bench_support::with_db_name(url, db_name).map_err(|e| {
            SkipReason(format!(
                "cannot address a fresh database on {}: {e}",
                super::super::claim_bench_support::redact_url(url)
            ))
        })
    }

    /// Drop a set of `(admin URL, database name)` pairs, ignoring failures.
    ///
    /// Used both by [`ShardCluster::teardown`] and by the provisioning error
    /// paths, so "the databases this run created get dropped" has one
    /// implementation rather than three.
    async fn drop_created(created: &[(String, String)]) -> Vec<String> {
        let mut failures = Vec::new();
        for (admin_url, name) in created {
            let Ok(mut admin) = <AsyncPgConnection as AsyncConnection>::establish(admin_url).await
            else {
                failures.push(format!("{name}: could not reconnect to drop it"));
                continue;
            };
            // `WITH (FORCE)` needs PostgreSQL 13+. A developer can point the
            // harness at an older local server. On 12 it is a *syntax error*,
            // and these failures are only recorded. So every scenario would
            // silently leak its databases there. Reuse the sibling
            // harness's version-neutral drop, not a second definition.
            super::super::claim_bench_support::db::drop_database_version_neutral(&mut admin, name)
                .await;
            let still_there =
                diesel::sql_query("SELECT COUNT(*) AS n FROM pg_database WHERE datname = $1")
                    .bind::<diesel::sql_types::Text, _>(name)
                    .get_result::<CountRow>(&mut admin)
                    .await
                    .map_or(0, |row| row.n);
            if still_there > 0 {
                failures.push(format!("{name}: still present after terminate-and-drop"));
            }
        }
        failures
    }

    /// Drop e2e shard databases left behind by an earlier run.
    ///
    /// `ShardCluster::teardown` drops what a run created on every ordinary and
    /// error return. A **panic** or a Ctrl-C skips it. Dropping a database is
    /// async, so `ShardCluster` cannot have a useful `Drop` (issue #1288).
    /// Sweeping at provisioning time, not at teardown, is what reclaims those
    /// databases. A run that panicked mid-sweep never reaches its own
    /// teardown. The next run's setup still passes through here.
    ///
    /// Mirrors `claim_bench_support::db::drop_stale_bench_databases` for the
    /// e2e name shape. A database belonging to a **live** run is skipped, so
    /// concurrent runs cannot delete each other's working set. Every failure
    /// here is ignored: a leaked database is untidy, but failing to reclaim
    /// one must never fail a benchmark.
    async fn drop_stale_e2e_databases(admin: &mut AsyncPgConnection) {
        #[derive(QueryableByName)]
        struct NameRow {
            #[diesel(sql_type = diesel::sql_types::Text)]
            datname: String,
        }

        // This reuses `E2E_DB_PREFIX` rather than a second copy of it. It is
        // only a loose prefilter, since `_` is a single-character wildcard in
        // `LIKE`. `sweep_step` below re-checks every candidate against the
        // full minted shape before anything destructive runs.
        let Ok(rows) = diesel::sql_query(format!(
            "SELECT datname FROM pg_database WHERE datname LIKE '{}%'",
            super::E2E_DB_PREFIX
        ))
        .load::<NameRow>(admin)
        .await
        else {
            return;
        };

        for row in rows {
            // The `LIKE` above is only a loose prefilter; every candidate is
            // re-checked here against the full minted shape before anything
            // destructive runs.
            if sweep_step(&row.datname) == super::super::claim_bench_support::SweepStep::Skip {
                continue;
            }
            // The server is the one party that sees every client, regardless
            // of host or PID namespace. A live run holds a lease connection
            // for its database's whole lifetime (see `ShardCluster::leases`).
            // Any backend at all therefore means the database is in use.
            if super::super::claim_bench_support::db::database_has_connections(admin, &row.datname)
                .await
            {
                continue;
            }
            super::super::claim_bench_support::db::drop_database_version_neutral(
                admin,
                &row.datname,
            )
            .await;
        }
    }

    /// Sweep stale e2e databases on `admin_url`'s server, then run `provision`
    /// while still holding the stale-database sweep lock.
    ///
    /// The lock must span `provision`, not just the sweep. A fresh database
    /// has no lease connection until [`create_shard_database_lease`] finishes
    /// connecting to it. A foreign sweep between `CREATE DATABASE` and that
    /// connect would otherwise see zero backends. It would then wrongly
    /// conclude the database is abandoned.
    ///
    /// Callers pass only the lease-acquisition step here, never the slower
    /// migration that follows it. `claim_bench_support::db::setup_bench_db`
    /// uses the same reasoning: it releases its own lock before its own
    /// migration. Holding this lock across a migration would serialize every
    /// other client's sweep-and-create against it, for no benefit. It also
    /// risks a peer's [`claim_bench_support::db::take_sweep_lock`] hitting its
    /// own wait ceiling.
    ///
    /// Skipped entirely against a testcontainer: nothing outside this process
    /// can reach that server, so there is nothing to sweep and no peer to
    /// serialize against.
    async fn with_stale_sweep<T>(
        admin_url: &str,
        provision: impl std::future::Future<Output = Result<T, SkipReason>>,
    ) -> Result<T, SkipReason> {
        let lock = super::super::claim_bench_support::db::take_sweep_lock(admin_url)
            .await
            .map_err(|e| SkipReason(e.0))?;
        let admin_db_url = super::super::claim_bench_support::db::admin_connection_url(admin_url)
            .map_err(|e| SkipReason(e.0))?;
        let mut admin = <AsyncPgConnection as AsyncConnection>::establish(&admin_db_url)
            .await
            .map_err(|e| SkipReason(format!("connect for the stale-database sweep: {e}")))?;
        drop_stale_e2e_databases(&mut admin).await;
        let result = provision.await;
        super::super::claim_bench_support::db::release_sweep_lock(lock).await;
        result
    }

    /// `CREATE DATABASE` plus the lease connect, with no migration.
    ///
    /// Kept separate from migration so [`with_stale_sweep`]'s lock can cover
    /// this step alone: the fast part that actually needs it. See
    /// [`provision_one_shard`], the only caller.
    async fn create_shard_database_lease(
        admin_url: &str,
        shard: ShardId,
    ) -> Result<(String, String, AsyncPgConnection), SkipReason> {
        let mut admin = <AsyncPgConnection as AsyncConnection>::establish(admin_url)
            .await
            .map_err(|e| {
                SkipReason(format!(
                    "connect {}: {e}",
                    super::super::claim_bench_support::redact_url(admin_url)
                ))
            })?;
        let seq = DB_SEQ.fetch_add(1, Ordering::Relaxed);
        // Shape: `{super::E2E_DB_PREFIX}{token}_{seq}_s{shard}`. See
        // `super::sweep_step`, which owns the rest of this shape and is the
        // authority a stale-database sweep checks a name against.
        let name = format!(
            "{}{}_{seq}_s{}",
            super::E2E_DB_PREFIX,
            run_token(),
            shard.as_i32()
        );
        diesel::sql_query(format!("CREATE DATABASE {name}"))
            .execute(&mut admin)
            .await
            .map_err(|e| SkipReason(format!("create database {name}: {e}")))?;
        let url = replace_database(admin_url, &name)?;
        // Every failure from here on must drop the database this function just
        // created, or a connect error orphans it.
        let created = [(admin_url.to_owned(), name.clone())];
        let mut conn = match <AsyncPgConnection as AsyncConnection>::establish(&url).await {
            Ok(conn) => conn,
            Err(e) => {
                drop_created(&created).await;
                return Err(SkipReason(format!("connect to fresh shard database: {e}")));
            }
        };
        // This connection is the lease `ShardCluster` holds for the shard
        // database's whole lifetime (see `ShardCluster::leases`). On a server
        // with `idle_session_timeout` set, an unarmed lease could be reaped
        // between scenarios. A sweep would then see zero backends and drop a
        // database this run still needs. Same defense as
        // `claim_bench_support::db::BenchDb`'s own lease.
        super::super::claim_bench_support::db::arm_lease_session(&mut conn).await;
        record_server_version(&mut conn).await;
        Ok((url, name, conn))
    }

    /// Provision one shard database: sweep and create it under the
    /// stale-database sweep lock, then migrate it after releasing that lock.
    ///
    /// `sweep` is false only for the testcontainer path, where nothing
    /// outside this process can reach the server.
    async fn provision_one_shard(
        admin_url: &str,
        shard: ShardId,
        sweep: bool,
    ) -> Result<(String, String, AsyncPgConnection, Option<ResetOutcome>), SkipReason> {
        let (url, name, mut conn) = if sweep {
            with_stale_sweep(admin_url, create_shard_database_lease(admin_url, shard)).await?
        } else {
            create_shard_database_lease(admin_url, shard).await?
        };
        if let Err(e) = conn.batch_execute(&autumn_harvest::test_init_sql()).await {
            drop(conn);
            drop_created(&[(admin_url.to_owned(), name)]).await;
            return Err(SkipReason(format!("migrate shard database: {e}")));
        }
        // With a stats snapshot to come, clear the setup out of both views.
        // The teardown snapshot then holds the scenario only, warmup included.
        // A failed reset is kept, so teardown can leave out the view that
        // still holds the setup.
        let raw = std::env::var(STATS_DIR_ENV_VAR).ok();
        let reset_failure = if stats_dir_from(raw.as_deref()).is_some() {
            Some(super::super::pg_stats_snapshot::reset_counters(&mut conn).await)
                .filter(|outcome| !outcome.is_clean())
        } else {
            None
        };
        Ok((url, name, conn, reset_failure))
    }

    /// Provision the first `count` of `admin_urls`, one shard per server.
    ///
    /// Sweeps every configured server first, not only the ones this run
    /// uses. `HARVEST_BENCH_SHARD_URLS` can list the whole compose topology
    /// while a partial run (`HARVEST_BENCH_SHARDS`) asks for fewer of them.
    /// A crashed larger run's databases on an omitted server would
    /// otherwise sit unreclaimed until a later run happens to visit that
    /// server again. A server this run cannot reach is only skipped, not
    /// fatal, since it is not one this run needs.
    ///
    /// Pulled out of [`setup_shards`] so it can be exercised directly, with
    /// a manually built URL list, instead of through the process-global
    /// `HARVEST_BENCH_SHARD_URLS` environment variable.
    pub async fn provision_independent_servers(
        admin_urls: &[&str],
        count: usize,
    ) -> Result<ShardCluster, SkipReason> {
        if admin_urls.len() < count {
            return Err(SkipReason(format!(
                "{SHARD_URLS_ENV_VAR} lists {} URL(s) but this scenario needs {count}; \
                 start the whole compose topology (see benchmarks/docker-compose.yml)",
                admin_urls.len()
            )));
        }
        for admin in admin_urls.iter().skip(count) {
            // Bounded: a server this run does not use must delay this
            // best-effort sweep, never hang it. An unreachable server
            // fails fast on its own. One that accepts the connection and
            // never answers would otherwise block until the outer cell
            // ceiling.
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(super::OMITTED_SERVER_SWEEP_TIMEOUT_SECS),
                with_stale_sweep(admin, async { Ok::<(), SkipReason>(()) }),
            )
            .await;
        }
        let mut urls = BTreeMap::new();
        let mut leases = BTreeMap::new();
        let mut reset_failures = BTreeMap::new();
        let mut created = Vec::new();
        for (idx, admin) in admin_urls.iter().take(count).enumerate() {
            let shard = ShardId::new(i32::try_from(idx).unwrap_or(0));
            // Each admin URL is potentially a different server, so the
            // stale-database sweep and its lock are per-shard here.
            match provision_one_shard(admin, shard, true).await {
                Ok((url, name, lease, reset_failure)) => {
                    urls.insert(shard, url);
                    created.push(((*admin).to_owned(), name));
                    leases.insert(shard, lease);
                    if let Some(e) = reset_failure {
                        reset_failures.insert(shard, e);
                    }
                }
                // Shard 3 of 4 failing is the common case (one server slower
                // to accept connections). Without this, shards 0-2 are
                // already created and migrated and nothing ever drops them.
                Err(e) => {
                    drop(leases);
                    drop_created(&created).await;
                    return Err(e);
                }
            }
        }
        Ok(ShardCluster {
            urls,
            topology: Topology::IndependentServers,
            created,
            _container: None,
            leases,
            reset_failures,
        })
    }

    /// Provision `shard_count` shards.
    ///
    /// Resolution order, most faithful first:
    ///
    /// 1. [`SHARD_URLS_ENV_VAR`] — one **admin** URL per shard, comma
    ///    separated. This is the committed compose topology, and the only mode
    ///    that yields [`Topology::IndependentServers`].
    /// 2. `HARVEST_TEST_DATABASE_URL` — one admin URL; `shard_count` databases
    ///    are created on it ([`Topology::SharedServer`]).
    /// 3. A `postgres:16` testcontainer, same shape as (2).
    /// 4. Neither available: `Err(SkipReason)`, so `cargo bench` on a laptop
    ///    with no Docker prints a notice and exits 0.
    ///
    /// Every mode creates **fresh, uniquely-named** databases, so a 4 000-row
    /// benchmark can never leak into a database somebody else is using.
    pub async fn setup_shards(shard_count: u32) -> Result<ShardCluster, SkipReason> {
        let count = shard_count as usize;
        if let Ok(raw) = std::env::var(SHARD_URLS_ENV_VAR) {
            let admin_urls: Vec<&str> = raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            return provision_independent_servers(&admin_urls, count).await;
        }

        let (admin_url, container) = if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
            (url, None)
        } else {
            let container = Postgres::default()
                .with_tag("16")
                .start()
                .await
                .map_err(|e| {
                    SkipReason(format!(
                        "no {SHARD_URLS_ENV_VAR}, no HARVEST_TEST_DATABASE_URL, and no Docker \
                         daemon ({e}); nothing to benchmark against"
                    ))
                })?;
            let host = container
                .get_host()
                .await
                .map_err(|e| SkipReason(format!("container host: {e}")))?;
            let port = container
                .get_host_port_ipv4(5432)
                .await
                .map_err(|e| SkipReason(format!("container port: {e}")))?;
            (
                format!("postgres://postgres:postgres@{host}:{port}/postgres"),
                Some(container),
            )
        };

        let mut urls = BTreeMap::new();
        let mut leases = BTreeMap::new();
        let mut reset_failures = BTreeMap::new();
        let mut created = Vec::new();
        // Every shard shares this one server, so each gets its own sweep and
        // lock hold. This is skipped only on the testcontainer path. Nothing
        // outside this process can reach that server at all.
        let sweep = container.is_none();
        for idx in 0..count {
            let shard = ShardId::new(i32::try_from(idx).unwrap_or(0));
            match provision_one_shard(&admin_url, shard, sweep).await {
                Ok((url, name, lease, reset_failure)) => {
                    urls.insert(shard, url);
                    created.push((admin_url.clone(), name));
                    leases.insert(shard, lease);
                    if let Some(e) = reset_failure {
                        reset_failures.insert(shard, e);
                    }
                }
                Err(e) => {
                    drop(leases);
                    drop_created(&created).await;
                    return Err(e);
                }
            }
        }
        Ok(ShardCluster {
            urls,
            topology: Topology::SharedServer,
            created,
            _container: container,
            leases,
            reset_failures,
        })
    }

    /// Build the bench pool of one shard.
    #[must_use]
    pub fn build_pool(url: &str) -> DbPool {
        build_pool_sized(url, POOL_SIZE_PER_SHARD)
    }

    /// Build a bench pool of `size` connections.
    #[must_use]
    pub fn build_pool_sized(url: &str, size: usize) -> DbPool {
        let manager = autumn_harvest::pool::engine_manager(url);
        autumn_harvest::pool::with_engine_timeouts(
            deadpool::managed::Pool::builder(manager).max_size(size),
            autumn_harvest::pool::DbRole::Hot,
            &autumn_harvest::pool::EngineDbTimeouts::default(),
        )
        .expect("bench pool timeouts are valid")
        .build()
        .expect("bench pool build failed")
    }

    /// One lazy pool per shard URL. A pool opens no connection until a
    /// caller checks one out.
    #[must_use]
    pub fn sharded_pool_from(urls: &BTreeMap<ShardId, String>) -> ShardedDbPool {
        let pools: BTreeMap<ShardId, DbPool> = urls
            .iter()
            .map(|(shard, url)| (*shard, build_pool(url)))
            .collect();
        ShardedDbPool::from_map(pools, ShardId::new(0))
    }

    impl ShardCluster {
        #[must_use]
        pub fn shard_ids(&self) -> Vec<ShardId> {
            self.urls.keys().copied().collect()
        }

        #[must_use]
        pub fn sharded_pool(&self) -> ShardedDbPool {
            sharded_pool_from(&self.urls)
        }

        /// Where this cell's shard databases run.
        #[must_use]
        pub fn host_layout(&self) -> super::HostLayout {
            super::host_layout(self.urls.values().map(String::as_str))
        }

        #[must_use]
        pub fn router(&self) -> ShardRouter {
            let ids = self.shard_ids();
            ShardRouter::new(ids.clone(), ids, ShardId::new(0))
        }

        /// Drop every database this run created.
        ///
        /// The suite provisions a fresh database per shard **per scenario**.
        /// Without teardown, a full 4x3 sweep against one operator-supplied
        /// server leaves dozens of multi-thousand-row databases behind.
        /// Failures are reported, never fatal: a benchmark that could not tidy
        /// up has still produced its numbers.
        pub async fn teardown(mut self) -> Vec<String> {
            // Release our own backends first, or `DROP DATABASE` blocks on them.
            self.leases.clear();
            drop_created(&self.created).await
        }

        /// [`Self::teardown`], with a stats snapshot of each shard first.
        ///
        /// With [`STATS_DIR_ENV_VAR`] set, this writes the stats views of each
        /// shard before the drop. The drop discards `pg_stat_user_tables`, so
        /// the snapshot comes first (issue #1956). Unset, this is
        /// [`Self::teardown`].
        pub async fn teardown_with_stats(mut self, scenario: BenchScenario) -> TeardownReport {
            let stats = self.snapshot_stats(scenario).await;
            let drops = self.teardown().await;
            TeardownReport { stats, drops }
        }

        /// Write each shard's stats views to [`STATS_DIR_ENV_VAR`], if set.
        ///
        /// Each snapshot runs on the shard's own lease. The lease is then this
        /// session, so it flushes its own counters on every server version.
        /// It also keeps the shard visible to a concurrent stale sweep until
        /// the drop. A failed or timed-out snapshot is a reported failure,
        /// never a panic, so the drop after it always runs.
        async fn snapshot_stats(&mut self, scenario: BenchScenario) -> Vec<String> {
            use super::super::pg_stats_snapshot::{
                SNAPSHOT_BOUND, SnapshotPlan, remove_snapshot, snapshot_conn_to_dir, snapshot_plan,
            };
            let raw = std::env::var(STATS_DIR_ENV_VAR).ok();
            let Some(dir) = stats_dir_from(raw.as_deref()) else {
                return Vec::new();
            };
            let mut failures = Vec::new();
            let shards = self.leases.len();
            for (shard, lease) in &mut self.leases {
                let index = usize::try_from(shard.as_i32()).unwrap_or_default();
                let label = stats_label(scenario, shards, index);
                let reset = self.reset_failures.get(shard).cloned().unwrap_or_default();
                let note = match snapshot_plan(&reset) {
                    SnapshotPlan::Refuse(reason) => {
                        // A pair from an older run must not pass for this one.
                        remove_snapshot(&dir, &label);
                        failures.push(format!("{label} stats snapshot: not written: {reason}"));
                        continue;
                    }
                    SnapshotPlan::Write { statements_note } => statements_note,
                };
                let outcome = tokio::time::timeout(
                    SNAPSHOT_BOUND,
                    snapshot_conn_to_dir(lease, &dir, &label, note.as_deref()),
                )
                .await;
                let failure = match outcome {
                    Ok(Ok(_)) => None,
                    Ok(Err(e)) => Some(e),
                    Err(_) => Some(format!("no result within {SNAPSHOT_BOUND:?}")),
                };
                if let Some(e) = failure {
                    remove_snapshot(&dir, &label);
                    failures.push(format!("{label} stats snapshot: {e}"));
                } else if let Some(note) = note {
                    failures.push(format!("{label} pg_stat_statements {note}"));
                }
            }
            failures
        }

        pub async fn connect(&self, shard: ShardId) -> AsyncPgConnection {
            <AsyncPgConnection as AsyncConnection>::establish(&self.urls[&shard])
                .await
                .expect("connect to shard database")
        }
    }

    // ── Observation sink ──────────────────────────────────────────────────

    /// What the bench handlers record. Shared with the worker through
    /// `HandlerRegistry`'s state map.
    #[derive(Default)]
    pub struct BenchObservations {
        /// `(harvest_task_queue.id, handler-entry host clock)` for every
        /// dispatched activity.
        activity_starts: Mutex<Vec<(Uuid, Timestamp)>>,
        /// Execution id -> the first instant the workflow's own code ran past
        /// `wait_for_signal`. First-wins, so a later replay of the same code
        /// cannot move an already-recorded observation.
        signal_observed: Mutex<BTreeMap<Uuid, Instant>>,
        /// Execution ids that reached the `wait_for_signal` call.
        parked: Mutex<std::collections::BTreeSet<Uuid>>,
        /// Activity dispatches that produced no sample because the context
        /// carried no task id. Counted rather than ignored, so the published
        /// population can be reconciled against the population that ran.
        unrecorded_dispatches: Mutex<usize>,
    }

    impl BenchObservations {
        #[must_use]
        pub fn activity_starts(&self) -> Vec<(Uuid, Timestamp)> {
            self.activity_starts.lock().expect("poisoned").clone()
        }

        #[must_use]
        pub fn parked_count(&self) -> usize {
            self.parked.lock().expect("poisoned").len()
        }

        #[must_use]
        pub fn signal_observation(&self, exec_id: Uuid) -> Option<Instant> {
            self.signal_observed
                .lock()
                .expect("poisoned")
                .get(&exec_id)
                .copied()
        }

        #[must_use]
        pub fn unrecorded_dispatches(&self) -> usize {
            *self.unrecorded_dispatches.lock().expect("poisoned")
        }

        fn record_unrecorded_dispatch(&self) {
            *self.unrecorded_dispatches.lock().expect("poisoned") += 1;
        }

        fn record_activity_start(&self, task_id: Uuid) {
            self.activity_starts
                .lock()
                .expect("poisoned")
                .push((task_id, Timestamp::now()));
        }

        fn record_parked(&self, exec_id: Uuid) {
            self.parked.lock().expect("poisoned").insert(exec_id);
        }

        fn record_signal_observed(&self, exec_id: Uuid) {
            self.signal_observed
                .lock()
                .expect("poisoned")
                .entry(exec_id)
                .or_insert_with(Instant::now);
        }
    }

    type BoxFut<'a> = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>,
    >;

    fn observations_of_activity(ctx: &ActivityContext) -> Arc<BenchObservations> {
        Arc::clone(
            ctx.state::<Arc<BenchObservations>>()
                .expect("BenchObservations must be registered in shared state"),
        )
    }

    fn observations_of_workflow(ctx: &WorkflowContext) -> Arc<BenchObservations> {
        Arc::clone(
            ctx.state::<Arc<BenchObservations>>()
                .expect("BenchObservations must be registered in shared state"),
        )
    }

    /// The canonical benchmark activity: records when the handler started and
    /// returns. Deliberately does no work — the number being published is the
    /// engine's, not the handler's.
    fn bench_activity(ctx: &ActivityContext, _input: serde_json::Value) -> BoxFut<'_> {
        Box::pin(async move {
            let observations = observations_of_activity(ctx);
            match ctx.info().task_id {
                Some(task_id) => observations.record_activity_start(task_id),
                // A queue-dispatched activity always has a task row; recording
                // the absence rather than ignoring it keeps the sample
                // population auditable (see `unrecorded_dispatches`).
                None => observations.record_unrecorded_dispatch(),
            }
            Ok(serde_json::json!({ "ok": true }))
        })
    }

    /// The canonical 3-activity workflow (issue #941, AC1 clause (a)).
    fn bench_workflow(ctx: &WorkflowContext, _input: serde_json::Value) -> BoxFut<'_> {
        Box::pin(async move {
            for name in BENCH_ACTIVITIES {
                ctx.execute_activity_raw(name, serde_json::Value::Null, BENCH_QUEUE)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            Ok(serde_json::json!({ "ok": true }))
        })
    }

    /// The zero-activity workflow. It returns at once, so a run costs only the
    /// engine's own start, claim and completion.
    fn bench_noop_workflow(_ctx: &WorkflowContext, _input: serde_json::Value) -> BoxFut<'_> {
        Box::pin(async move { Ok(serde_json::json!({ "ok": true })) })
    }

    /// Parks on a signal, then records the instant its own code resumed.
    ///
    /// Both records are side-effect-only sinks: nothing the workflow does
    /// afterwards depends on them, so the handler stays deterministic. Recording
    /// is first-wins per execution, which is what makes a later replay of this
    /// same line harmless.
    fn bench_signal_workflow(ctx: &WorkflowContext, _input: serde_json::Value) -> BoxFut<'_> {
        Box::pin(async move {
            let exec_id = ctx.info().execution_id.as_uuid();
            let observations = observations_of_workflow(ctx);
            observations.record_parked(exec_id);
            let _payload = ctx
                .wait_for_signal(BENCH_SIGNAL)
                .await
                .map_err(|e| e.to_string())?;
            observations.record_signal_observed(exec_id);
            Ok(serde_json::json!({ "ok": true }))
        })
    }

    fn workflow_info(
        name: &'static str,
        handler: autumn_harvest::info::WorkflowHandlerFn,
    ) -> WorkflowInfo {
        WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name,
            module: "e2e_bench_support",
            handler,
            execution_timeout: None,
            chain_execution_timeout: None,
            sla: None,
            concurrency: None,
            debounce: None,
            batch: None,
            throttle: None,
            max_input_bytes: None,
            owner: None,
            runbook_url: None,
            severity: None,
            description: None,
            input_schema: None,
            output_schema: None,
            error_schema: None,
            retry_policy: None,
        }
    }

    fn activity_info(name: &'static str) -> ActivityInfo {
        ActivityInfo {
            name,
            module: "e2e_bench_support",
            default_retry_policy: None,
            default_start_to_close: Some(std::time::Duration::from_secs(30)),
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: Some(BENCH_QUEUE),
            max_concurrent: None,
            concurrency_key: None,
            is_local: false,
            max_input_bytes: None,
            max_result_bytes: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            requires: None,
            handler: bench_activity,
            input_schema: None,
            output_schema: None,
        }
    }

    /// Persist and claim durations, kept while [`super::COMMIT_PROBE_ENV_VAR`]
    /// is `1` (issue #2011).
    #[derive(Default)]
    pub struct CommitProbe {
        persist: Mutex<Vec<f64>>,
        claim: Mutex<Vec<f64>>,
        /// Issue #2248: each claim with its kind.
        claim_kinds: Mutex<Vec<(ClaimKind, f64)>>,
        /// Issue #2248: each phase of each decision persist.
        phases: Mutex<Vec<(PersistPhase, f64)>>,
    }

    /// The samples that [`CommitProbe::take`] returns.
    pub struct ProbeSamples {
        pub persist: Vec<f64>,
        pub claim: Vec<f64>,
        pub claim_kinds: Vec<(ClaimKind, f64)>,
        pub phases: Vec<(PersistPhase, f64)>,
    }

    impl CommitProbe {
        /// Return the samples and clear them.
        pub fn take(&self) -> ProbeSamples {
            fn take<T>(samples: &Mutex<Vec<T>>) -> Vec<T> {
                std::mem::take(&mut *samples.lock().unwrap_or_else(PoisonError::into_inner))
            }
            ProbeSamples {
                persist: take(&self.persist),
                claim: take(&self.claim),
                claim_kinds: take(&self.claim_kinds),
                phases: take(&self.phases),
            }
        }
    }

    impl MetricsRecorder for CommitProbe {
        /// `false`, so the worker starts no metric sampler. A sampler issues
        /// its own queries and adds load to the durations that the probe
        /// measures. The worker records persist and claim durations anyway.
        fn is_enabled(&self) -> bool {
            false
        }

        fn record_db_query_duration(&self, op: DbOp, _shard: u16, seconds: f64) {
            let samples = match op {
                DbOp::Persist => &self.persist,
                DbOp::Claim => &self.claim,
                DbOp::Scan | DbOp::Heartbeat => return,
            };
            samples
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(seconds);
        }

        fn record_claim_duration(&self, kind: ClaimKind, shard: u16, seconds: f64) {
            self.record_db_query_duration(DbOp::Claim, shard, seconds);
            self.claim_kinds
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((kind, seconds));
        }

        fn record_persist_phase(&self, phase: PersistPhase, _shard: u16, seconds: f64) {
            self.phases
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((phase, seconds));
        }
    }

    /// The process-wide probe, or `None` when it is off.
    pub fn commit_probe() -> Option<&'static Arc<CommitProbe>> {
        static PROBE: OnceLock<Option<Arc<CommitProbe>>> = OnceLock::new();
        PROBE
            .get_or_init(|| {
                let raw = std::env::var(super::COMMIT_PROBE_ENV_VAR).ok();
                super::commit_probe_enabled(raw.as_deref()).then(Arc::default)
            })
            .as_ref()
    }

    /// Drop the samples so far, so a cell reports only its measured window.
    pub fn reset_commit_probe() {
        if let Some(probe) = commit_probe() {
            probe.take();
        }
    }

    /// The probe notes of a cell: persist and claim durations, and the
    /// latency of each run whose workflow id starts with `{prefix}-`.
    pub async fn commit_probe_report(cluster: &ShardCluster, prefix: &str) -> Vec<String> {
        let Some(probe) = commit_probe() else {
            return Vec::new();
        };
        let samples = probe.take();
        let mut latencies = Vec::new();
        for shard in cluster.shard_ids() {
            let mut conn = cluster.connect(shard).await;
            latencies.extend(run_latencies(&mut conn, prefix).await);
        }
        let mut notes =
            super::commit_probe_notes(&samples.persist, &samples.claim, latencies.len());
        notes.extend(super::claim_kind_notes(&samples.claim_kinds));
        notes.extend(super::persist_phase_notes(&samples.phases));
        if !latencies.is_empty() {
            latencies.sort_by(f64::total_cmp);
            notes.push(format!(
                "commit probe: {} runs, start to completion p50 {:.2} ms, p99 {:.2} ms",
                latencies.len(),
                super::percentile_ms(&latencies, 50),
                super::percentile_ms(&latencies, 99)
            ));
        }
        notes
    }

    #[derive(QueryableByName)]
    struct LatencyRow {
        #[diesel(sql_type = diesel::sql_types::Double)]
        secs: f64,
    }

    /// The start-to-completion time, in seconds, of each completed run whose
    /// workflow id starts with `{prefix}-`.
    ///
    /// `started_at` is the database clock at the start, and `completed_at`
    /// is the worker host clock. The host-to-database offset thus adds to
    /// each value. The dispatch scenario measures that offset.
    async fn run_latencies(conn: &mut AsyncPgConnection, prefix: &str) -> Vec<f64> {
        diesel::sql_query(
            "SELECT EXTRACT(EPOCH FROM (completed_at - started_at))::float8 AS secs \
             FROM harvest_workflow_executions \
             WHERE state = 'COMPLETED' AND completed_at IS NOT NULL AND workflow_id LIKE $1",
        )
        .bind::<diesel::sql_types::Text, _>(format!("{prefix}-%"))
        .load::<LatencyRow>(conn)
        .await
        .expect("load bench run latencies")
        .into_iter()
        .map(|row| row.secs)
        .collect()
    }

    /// Counts each `outcome` of `harvest.workflow.resident` (issue #2007).
    ///
    /// The `throughput` scenario reports the counts in its notes. The
    /// recorder forwards query durations to the commit probe when the probe
    /// is on. Every other recorder method stays a no-op.
    #[derive(Default)]
    pub struct ResidentCounts {
        /// Each `outcome` label value to its count.
        counts: Mutex<BTreeMap<String, u64>>,
    }

    impl ResidentCounts {
        /// A copy of the counts so far.
        #[must_use]
        pub fn snapshot(&self) -> BTreeMap<String, u64> {
            self.counts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }

        /// A copy of the counts once they stop changing.
        ///
        /// A closed loop returns when its runs are terminal. A decision
        /// attempt can still be in flight, and it records its sample later.
        /// The snapshot waits until two reads 250 ms apart agree, for at most
        /// ten seconds. A phase boundary then falls between samples.
        pub async fn settled_snapshot(&self) -> BTreeMap<String, u64> {
            let mut last = self.snapshot();
            for _ in 0..40 {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                let now = self.snapshot();
                if now == last {
                    break;
                }
                last = now;
            }
            last
        }
    }

    impl MetricsRecorder for ResidentCounts {
        /// `false`, as for [`CommitProbe`]. A metric sampler would add its
        /// own queries to the measured load.
        fn is_enabled(&self) -> bool {
            false
        }

        fn record_db_query_duration(&self, op: DbOp, shard: u16, seconds: f64) {
            if let Some(probe) = commit_probe() {
                probe.record_db_query_duration(op, shard, seconds);
            }
        }

        fn record_claim_duration(&self, kind: ClaimKind, shard: u16, seconds: f64) {
            if let Some(probe) = commit_probe() {
                probe.record_claim_duration(kind, shard, seconds);
            }
        }

        fn record_persist_phase(&self, phase: PersistPhase, shard: u16, seconds: f64) {
            if let Some(probe) = commit_probe() {
                probe.record_persist_phase(phase, shard, seconds);
            }
        }

        fn record_workflow_resident(
            &self,
            _workflow_name: &str,
            _queue: &str,
            outcome: ResidentOutcome,
        ) {
            *self
                .counts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(outcome.as_str().to_owned())
                .or_default() += 1;
        }
    }

    /// Renders the resident outcomes that `after` adds to `before`.
    #[must_use]
    pub fn resident_note(before: &BTreeMap<String, u64>, after: &BTreeMap<String, u64>) -> String {
        let delta: BTreeMap<&str, u64> = after
            .iter()
            .map(|(key, n)| (key.as_str(), n - before.get(key).copied().unwrap_or(0)))
            .filter(|(_, n)| *n > 0)
            .collect();
        let hits = delta.get("hit").copied().unwrap_or(0);
        let total: u64 = delta.values().sum();
        let replays = delta
            .iter()
            .filter(|(key, _)| **key != "hit")
            .map(|(key, n)| format!("{key} {n}"))
            .collect::<Vec<_>>()
            .join(", ");
        #[allow(
            clippy::cast_precision_loss,
            reason = "decision counts here are far below 2^53"
        )]
        let rate = if total == 0 {
            "n/a".to_owned()
        } else {
            format!("{:.1}%", hits as f64 * 100.0 / total as f64)
        };
        format!(
            "resident decisions (issue #2007, measured loop): {hits} hits of {total}, \
             hit rate {rate}; replays: {}",
            if replays.is_empty() { "none" } else { &replays }
        )
    }

    /// The decision counts of the measured loop (issue #2252).
    ///
    /// Each run of the canonical workflow makes `per_run` decisions, and its
    /// first decision has no resident state. The note gives the extra
    /// decisions, and the hit rate over the decisions after the first.
    #[must_use]
    pub fn decision_note(
        before: &BTreeMap<String, u64>,
        after: &BTreeMap<String, u64>,
        runs: u64,
        per_run: u64,
    ) -> String {
        let delta = |key: &str| {
            after.get(key).copied().unwrap_or(0) - before.get(key).copied().unwrap_or(0)
        };
        let total: u64 = after.keys().map(|key| delta(key)).sum();
        let hits = delta("hit");
        let extra = i128::from(total) - i128::from(runs * per_run);
        let extra_cold = i128::from(delta("cold")) - i128::from(runs);
        let continuations = total.saturating_sub(runs);
        #[allow(
            clippy::cast_precision_loss,
            reason = "decision counts here are far below 2^53"
        )]
        let rate = if continuations == 0 {
            "n/a".to_owned()
        } else {
            format!("{:.1}%", hits as f64 * 100.0 / continuations as f64)
        };
        format!(
            "decisions (issue #2252, measured loop): {total} for {runs} runs, {extra} extra, \
             {extra_cold} extra cold; continuation hit rate {rate}"
        )
    }

    #[test]
    fn the_decision_note_counts_extra_decisions_and_continuation_hits() {
        let counts = ResidentCounts::default();
        let before = counts.snapshot();
        for _ in 0..2 {
            counts.record_workflow_resident("wf", "q", ResidentOutcome::Cold);
            for _ in 0..3 {
                counts.record_workflow_resident("wf", "q", ResidentOutcome::Hit);
            }
        }
        assert_eq!(
            decision_note(&before, &counts.snapshot(), 2, 4),
            "decisions (issue #2252, measured loop): 8 for 2 runs, 0 extra, 0 extra cold; \
             continuation hit rate 100.0%"
        );
        counts.record_workflow_resident("wf", "q", ResidentOutcome::Cold);
        assert!(
            decision_note(&before, &counts.snapshot(), 2, 4)
                .ends_with("9 for 2 runs, 1 extra, 1 extra cold; continuation hit rate 85.7%")
        );
    }

    #[test]
    fn the_resident_note_counts_only_the_measured_decisions() {
        let counts = ResidentCounts::default();
        counts.record_workflow_resident("wf", "q", ResidentOutcome::Cold);
        let before = counts.snapshot();
        counts.record_workflow_resident("wf", "q", ResidentOutcome::Cold);
        for _ in 0..3 {
            counts.record_workflow_resident("wf", "q", ResidentOutcome::Hit);
        }
        assert_eq!(
            resident_note(&before, &counts.snapshot()),
            "resident decisions (issue #2007, measured loop): 3 hits of 4, hit rate 75.0%; \
             replays: cold 1"
        );
        assert!(resident_note(&before, &before).ends_with("hit rate n/a; replays: none"));
    }

    /// Build the registry both bench workflows and all three activities share.
    #[must_use]
    pub fn build_registry() -> (Arc<HandlerRegistry>, Arc<BenchObservations>) {
        build_registry_with_metrics(commit_probe().map_or_else(
            || Arc::new(NoOpMetrics) as Arc<dyn MetricsRecorder>,
            |probe| Arc::clone(probe) as Arc<dyn MetricsRecorder>,
        ))
    }

    /// [`build_registry`] with `metrics` as the recorder.
    #[must_use]
    pub fn build_registry_with_metrics(
        metrics: Arc<dyn MetricsRecorder>,
    ) -> (Arc<HandlerRegistry>, Arc<BenchObservations>) {
        let telemetry = Arc::new(TelemetryConfig::builder().metrics(metrics).build());
        let observations = Arc::new(BenchObservations::default());
        let mut state = std::collections::HashMap::new();
        state.insert(
            std::any::TypeId::of::<Arc<BenchObservations>>(),
            Box::new(Arc::clone(&observations)) as Box<dyn std::any::Any + Send + Sync>,
        );
        let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
            vec![
                workflow_info(BENCH_WORKFLOW, bench_workflow),
                workflow_info(BENCH_SIGNAL_WORKFLOW, bench_signal_workflow),
                workflow_info(BENCH_NOOP_WORKFLOW, bench_noop_workflow),
            ],
            BENCH_ACTIVITIES.iter().map(|n| activity_info(n)).collect(),
            Arc::new(state),
            telemetry,
        ));
        (registry, observations)
    }

    /// Wait until owners hold every partition of the database (issue #2252).
    async fn wait_for_every_partition_owned(conn: &mut AsyncPgConnection) {
        #[derive(diesel::QueryableByName)]
        struct Held {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            n: i64,
        }
        let deadline = Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let held: Held = diesel::sql_query(
                "SELECT count(*)::bigint AS n FROM harvest_decision_owner \
                 WHERE holder IS NOT NULL AND lease_until > clock_timestamp()",
            )
            .get_result(conn)
            .await
            .expect("count owned partitions");
            if held.n == 512 {
                return;
            }
            assert!(Instant::now() < deadline, "owners hold {} of 512", held.n);
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// A running worker fleet: one worker pinned per shard.
    pub struct Fleet {
        workers: Vec<Arc<Worker>>,
        handles: Vec<tokio::task::JoinHandle<()>>,
    }

    impl Fleet {
        /// Shut every worker down, and **abort** any that does not stop in time.
        ///
        /// `timeout(_, handle)` consumes the `JoinHandle` and dropping it
        /// *detaches* the task rather than stopping it. A detached worker keeps
        /// claiming from a pool whose database the next line drops. It burns
        /// CPU through the remaining cells of a twelve-cell sweep and perturbs
        /// their measurements. So the handle is kept and aborted.
        pub async fn stop(mut self) {
            for worker in &self.workers {
                worker.shutdown();
            }
            for handle in std::mem::take(&mut self.handles) {
                let abort = handle.abort_handle();
                if tokio::time::timeout(std::time::Duration::from_secs(15), handle)
                    .await
                    .is_err()
                {
                    abort.abort();
                }
            }
        }
    }

    /// Abort every worker when a `Fleet` is dropped without [`Fleet::stop`].
    ///
    /// The panic path (PR #1282). `benches/e2e_bench.rs` runs each cell in its
    /// own task, so a panic fails that cell, not the sweep. But unwinding only
    /// *drops* the `Fleet`, and dropping a `JoinHandle` detaches its task. Those
    /// workers then keep polling the abandoned databases for the remaining
    /// eleven cells. They consume CPU and connections and perturb the
    /// measurements the containment protects.
    ///
    /// `abort()` is synchronous, so it works from `Drop` where an async
    /// shutdown cannot. On the ordinary path `stop` has already taken the
    /// handles and this loop is empty.
    impl Drop for Fleet {
        fn drop(&mut self) {
            for worker in &self.workers {
                worker.shutdown();
            }
            for handle in &self.handles {
                handle.abort();
            }
        }
    }

    /// Build one bench worker pinned to `shard`.
    ///
    /// The in-process fleet and each capacity worker process build their
    /// workers here, so both run the same configuration.
    #[must_use]
    pub fn build_worker(
        shard: ShardId,
        notification_urls: &[(ShardId, String)],
        sharded: &ShardedDbPool,
        registry: &Arc<HandlerRegistry>,
        worker_id: String,
    ) -> Arc<Worker> {
        let worker_config = WorkerConfig::default()
            .with_queues([BENCH_QUEUE])
            .with_shard_assignments([shard])
            .with_shard_notification_database_urls(notification_urls.to_vec());
        let mut runtime: WorkerRuntimeConfig = worker_config.into();
        runtime.worker_id = worker_id;
        runtime.poll_interval = std::time::Duration::from_millis(POLL_INTERVAL_MS);
        runtime.shutdown_timeout = std::time::Duration::from_secs(5);
        (
            runtime.max_concurrent_workflows,
            runtime.max_concurrent_activities,
        ) = super::worker_slots(std::env::var(super::WORKER_SLOTS_ENV_VAR).ok().as_deref());
        if let Some(loops) =
            super::claim_loops_override(std::env::var(super::CLAIM_LOOPS_ENV_VAR).ok().as_deref())
        {
            runtime.max_concurrent_claims = loops;
        }
        // Unset keeps one row per claim, not the worker default. The
        // published baselines were taken that way.
        runtime.claim_batch_max =
            super::claim_batch_override(std::env::var(super::CLAIM_BATCH_ENV_VAR).ok().as_deref());
        if !super::claim_lean_enabled(std::env::var(super::CLAIM_LEAN_ENV_VAR).ok().as_deref()) {
            runtime.claim_lean = false;
        }
        runtime.eager_activity_start =
            super::eager_start_enabled(std::env::var(super::EAGER_ENV_VAR).ok().as_deref());
        runtime.sharded_pool = Some(sharded.clone());
        Arc::new(Worker::new(runtime, Arc::clone(registry)).expect("bench worker should build"))
    }

    /// Start [`WORKERS_PER_SHARD`] workers per shard, each pinned to its shard
    /// and listening on that shard's own database.
    ///
    /// Each worker task holds one `census` guard for its whole life. After a
    /// forced abort (a timed-out cell), the caller can poll `census`. It
    /// learns once every worker this call started has actually stopped, not
    /// merely been asked to.
    #[must_use]
    pub fn start_fleet(
        cluster: &ShardCluster,
        sharded: &ShardedDbPool,
        registry: &Arc<HandlerRegistry>,
        census: &super::TaskCensus,
    ) -> Fleet {
        let notification_urls: Vec<(ShardId, String)> = cluster
            .urls
            .iter()
            .map(|(shard, url)| (*shard, url.clone()))
            .collect();
        let mut workers = Vec::new();
        let mut handles = Vec::new();
        for shard in cluster.shard_ids() {
            for replica in 0..WORKERS_PER_SHARD {
                let worker = build_worker(
                    shard,
                    &notification_urls,
                    sharded,
                    registry,
                    format!("bench-s{}-{replica}", shard.as_i32()),
                );
                let pool = sharded
                    .exact_pool_for(shard)
                    .expect("shard pool present")
                    .clone();
                let runner = Arc::clone(&worker);
                let guard = census.enter();
                handles.push(tokio::spawn(async move {
                    let _guard = guard;
                    runner.run(&pool).await;
                }));
                workers.push(worker);
            }
        }
        Fleet { workers, handles }
    }

    // ── Seeding ───────────────────────────────────────────────────────────

    /// The start parameters every bench seeder and generator uses.
    #[must_use]
    pub fn start_params<'a>(
        exec_id: ExecutionId,
        workflow_name: &'a str,
        workflow_id: &'a str,
    ) -> StartWorkflowParams<'a> {
        StartWorkflowParams {
            workflow_name,
            workflow_id,
            exec_id,
            input: serde_json::json!({}).into(),
            parent_id: None,
            queue_name: BENCH_QUEUE,
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: autumn_harvest::WorkflowIdReusePolicy::AllowDuplicate,
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: autumn_harvest::types::Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,
            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        }
    }

    /// Start `count` workflows of `workflow_name` on `shard`, tagged with
    /// `cohort` so warmup and measured populations never mix.
    pub async fn seed_workflows(
        cluster: &ShardCluster,
        shard: ShardId,
        workflow_name: &str,
        cohort: &str,
        count: usize,
    ) -> Vec<ExecutionId> {
        seed_workflows_on(&cluster.urls[&shard], shard, workflow_name, cohort, count).await
    }

    /// [`seed_workflows`] against a shard URL, so seeding can be spawned per
    /// shard without borrowing the cluster.
    pub async fn seed_workflows_on(
        url: &str,
        shard: ShardId,
        workflow_name: &str,
        cohort: &str,
        count: usize,
    ) -> Vec<ExecutionId> {
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(url)
            .await
            .expect("connect to seed shard database");
        let mut ids = Vec::with_capacity(count);
        for i in 0..count {
            let exec_id = ExecutionId::new_for_shard(shard);
            let workflow_id = format!("{cohort}-s{}-{i}", shard.as_i32());
            start_or_load_workflow_execution(
                &mut conn,
                start_params(exec_id, workflow_name, &workflow_id),
                None,
            )
            .await
            .expect("seed bench workflow");
            ids.push(exec_id);
        }
        ids
    }

    #[derive(QueryableByName)]
    struct CountRow {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }

    #[derive(QueryableByName)]
    struct CompletionRow {
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = jiff_diesel::Timestamp)]
        completed_at: Timestamp,
    }

    #[derive(QueryableByName)]
    struct TaskCreatedRow {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        id: Uuid,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
        #[diesel(deserialize_as = autumn_harvest::time::sql::NullableTimestamp)]
        created_at: Option<Timestamp>,
    }

    #[derive(QueryableByName)]
    struct NowRow {
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = jiff_diesel::Timestamp)]
        now: Timestamp,
    }

    async fn completed_count(conn: &mut AsyncPgConnection, cohort: &str) -> i64 {
        diesel::sql_query(
            "SELECT COUNT(*) AS n FROM harvest_workflow_executions \
             WHERE state = 'COMPLETED' AND workflow_id LIKE $1",
        )
        .bind::<diesel::sql_types::Text, _>(format!("{cohort}-%"))
        .get_result::<CountRow>(conn)
        .await
        .expect("count completed bench workflows")
        .n
    }

    async fn completion_times(conn: &mut AsyncPgConnection, cohort: &str) -> Vec<Timestamp> {
        diesel::sql_query(
            "SELECT completed_at FROM harvest_workflow_executions \
             WHERE state = 'COMPLETED' AND completed_at IS NOT NULL AND workflow_id LIKE $1 \
             ORDER BY completed_at",
        )
        .bind::<diesel::sql_types::Text, _>(format!("{cohort}-%"))
        .load::<CompletionRow>(conn)
        .await
        .expect("load bench completion times")
        .into_iter()
        .map(|r| r.completed_at)
        .collect()
    }

    /// Median host-to-database clock offset, in milliseconds.
    ///
    /// Published, not assumed away. The activity-dispatch measurement spans a
    /// database timestamp and a host timestamp. A reader gets the size of that
    /// error term, not a promise that it is zero.
    pub async fn clock_offset_ms(conn: &mut AsyncPgConnection) -> f64 {
        let mut samples = Vec::new();
        for _ in 0..7 {
            let before = Timestamp::now();
            let row = diesel::sql_query("SELECT now() AS now")
                .get_result::<NowRow>(conn)
                .await
                .expect("probe database clock");
            let after = Timestamp::now();
            let midpoint = before + (after - before) / 2;
            #[allow(
                clippy::cast_precision_loss,
                reason = "microsecond offsets on one host are far below 2^53"
            )]
            let offset = autumn_harvest::time::num_microseconds(row.now - midpoint).unwrap_or(0)
                as f64
                / 1000.0;
            samples.push(offset);
        }
        samples.sort_by(f64::total_cmp);
        samples[samples.len() / 2]
    }

    // ── HTTP signal endpoint ──────────────────────────────────────────────

    /// A running minimal HTTP/1.1 endpoint serving exactly the plugin's signal
    /// route shape.
    ///
    /// This is **not** autumn-web's router: it carries no auth, tracing,
    /// rate-limit or payload-schema middleware. It exists so the published
    /// round-trip includes a real loopback socket and real request framing. It
    /// calls the same `signal::send_signal` entry point as the plugin route. See
    /// "Known limitations" in `docs/benchmarks.md`.
    pub struct SignalServer {
        pub addr: std::net::SocketAddr,
        handle: tokio::task::JoinHandle<()>,
    }

    impl SignalServer {
        /// Stop accepting and abort every in-flight connection task.
        ///
        /// Aborting the accept loop drops its `JoinSet`, which aborts the
        /// connection tasks with it. So no task still holds a pooled connection
        /// when the caller drops the pool and `teardown` drops the databases.
        pub fn stop(&self) {
            self.handle.abort();
        }
    }

    /// Abort the accept loop when a `SignalServer` is dropped without
    /// [`SignalServer::stop`].
    ///
    /// The panic path, one layer further out than `Fleet`'s (PR #1282).
    /// `run_signal_roundtrip` can panic after the server is spawned. Then
    /// unwinding merely *drops* this handle, and dropping a `JoinHandle`
    /// detaches its task. The accept loop would keep running through every
    /// later cell of the sweep. It would hold its `ShardedDbPool` clone and its
    /// idle connections. This impl and `Fleet`'s `Drop` make per-cell
    /// containment real.
    ///
    /// `stop` takes `&self`, so it does not drop the `SignalServer` value. On
    /// the ordinary path, this impl runs later, when that value leaves scope.
    /// It then aborts an already-aborted task, which is a no-op.
    impl Drop for SignalServer {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    /// Bind the signal endpoint on loopback and start serving.
    ///
    /// The accept loop, and every connection it spawns, holds one `census`
    /// guard for its whole life. After a forced abort (a timed-out cell),
    /// the caller can poll `census`. It learns once the loop and every
    /// connection it started have actually stopped, not merely been asked
    /// to.
    ///
    /// # Errors
    ///
    /// Returns the bind/accept error if loopback is unavailable.
    pub async fn spawn_signal_server(
        sharded: ShardedDbPool,
        census: super::TaskCensus,
    ) -> std::io::Result<SignalServer> {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
        let addr = listener.local_addr()?;
        // Entered here, before `spawn`, not inside the spawned future. A task
        // aborted before its first poll never runs its own body, so a guard
        // entered there would never register at all. `census.outstanding()`
        // must count this task for its entire life. That includes the
        // sliver between `spawn` and that first poll.
        let accept_loop_guard = census.enter();
        let handle = tokio::spawn(async move {
            let _accept_loop_guard = accept_loop_guard;
            // Connection tasks are tracked, not detached. `stop` must guarantee
            // that no task holds a pooled connection when the caller drops the
            // pool and the databases.
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let accepted = tokio::select! {
                    accepted = listener.accept() => accepted,
                    // Reap finished connection tasks so the set does not grow
                    // for the life of the scenario.
                    Some(_) = connections.join_next(), if !connections.is_empty() => continue,
                };
                // A transient accept error (EMFILE under load) must not retire
                // the endpoint for the rest of the run. Every later signal
                // would then count as a failure, and the cell would blame the
                // engine.
                let Ok((mut socket, _)) = accepted else {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    continue;
                };
                let sharded = sharded.clone();
                let connection_guard = census.enter();
                connections.spawn(async move {
                    let _connection_guard = connection_guard;
                    let _ = socket.set_nodelay(true);
                    let mut buf = Vec::with_capacity(512);
                    let request = loop {
                        let mut chunk = [0_u8; 512];
                        let read = tokio::time::timeout(
                            SIGNAL_SOCKET_TIMEOUT,
                            socket.read(&mut chunk),
                        )
                        .await;
                        match read {
                            Ok(Ok(0) | Err(_)) | Err(_) => return,
                            Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
                        }
                        match super::parse_http_request(&buf) {
                            super::HttpParse::Complete(request) => break Some(request),
                            super::HttpParse::Incomplete => (),
                            // Answer rather than wait: see `HttpParse`.
                            super::HttpParse::Malformed => break None,
                        }
                    };
                    let status = match request {
                        Some(request) => serve_signal(&sharded, &request).await,
                        None => 400,
                    };
                    let body = if status == 200 { "{\"ok\":true}" } else { "{}" };
                    let response = format!(
                        "HTTP/1.1 {status} {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        if status == 200 { "OK" } else { "Error" },
                        body.len(),
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.flush().await;
                });
            }
        });
        Ok(SignalServer { addr, handle })
    }

    async fn serve_signal(sharded: &ShardedDbPool, request: &super::ParsedRequest) -> u16 {
        if request.method != "POST" {
            return 405;
        }
        let Some((raw_exec_id, signal_name)) = super::parse_signal_route(&request.path) else {
            return 404;
        };
        let Ok(exec_id) = raw_exec_id.parse::<ExecutionId>() else {
            return 400;
        };
        let payload: serde_json::Value =
            serde_json::from_str(&request.body).unwrap_or(serde_json::Value::Null);
        // The exec id encodes its shard, so the endpoint routes exactly the way
        // the management API does.
        let Ok(mut conn) = sharded.pool_for_execution(exec_id).get().await else {
            return 503;
        };
        match signal::send_signal(&mut conn, exec_id, signal_name, payload).await {
            Ok(()) => 200,
            Err(_) => 500,
        }
    }

    /// Send one signal over HTTP and return the instant the request left this
    /// process plus the response status.
    ///
    /// A fresh connection per request: slightly pessimistic against a
    /// keep-alive client, and it keeps the measured path identical for every
    /// sample.
    pub async fn send_signal_over_http(
        addr: std::net::SocketAddr,
        exec_id: ExecutionId,
        signal_name: &str,
    ) -> (Instant, Option<u16>) {
        let request =
            super::signal_request_bytes(&addr.to_string(), &exec_id.to_string(), signal_name, "{}");
        let sent_at = Instant::now();
        let Ok(mut stream) = tokio::net::TcpStream::connect(addr).await else {
            return (sent_at, None);
        };
        let _ = stream.set_nodelay(true);
        if stream.write_all(&request).await.is_err() {
            return (sent_at, None);
        }
        let mut response = Vec::with_capacity(128);
        // Bounded. An unbounded `read_to_end` against a silent peer parks the
        // whole scenario past its budget. The signalling loop checks the
        // deadline only between sends.
        if tokio::time::timeout(SIGNAL_SOCKET_TIMEOUT, stream.read_to_end(&mut response))
            .await
            .is_err()
        {
            return (sent_at, None);
        }
        (sent_at, super::parse_status_code(&response))
    }

    #[derive(QueryableByName)]
    struct VersionRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        version: String,
    }

    /// Every DISTINCT server `version()` this run provisioned against.
    ///
    /// Recorded during provisioning rather than probed from an environment
    /// variable, because on the testcontainer path there is no such variable
    /// (PR #1282). The probe returned `None`. The published environment block
    /// then simply omitted the Postgres version for an otherwise good run.
    /// `postgres:16` is a moving tag, and the doc treats the exact version as
    /// reproduction metadata. So "unknown" is not an acceptable answer for a
    /// run that had a server in front of it.
    ///
    /// A set rather than a single value (PR #1282). In
    /// `HARVEST_BENCH_SHARD_URLS` mode the shards are independent servers, and
    /// nothing makes them the same build. Recording only the first would print
    /// shard 0's version as though it described the whole sweep. The page
    /// treats the exact version as load-bearing. A homogeneous topology still
    /// renders as one string.
    static PROVISIONED_VERSIONS: Mutex<std::collections::BTreeSet<String>> =
        Mutex::new(std::collections::BTreeSet::new());

    async fn record_server_version(conn: &mut AsyncPgConnection) {
        if let Ok(row) = diesel::sql_query("SELECT version() AS version")
            .get_result::<VersionRow>(conn)
            .await
        {
            PROVISIONED_VERSIONS
                .lock()
                .expect("poisoned")
                .insert(row.version);
        }
    }

    /// The Postgres version this run measured against, for the report's
    /// environment block. `None` only when no server was ever reached.
    #[must_use]
    pub fn provisioned_postgres_version() -> Option<String> {
        let versions = PROVISIONED_VERSIONS.lock().expect("poisoned");
        if versions.is_empty() {
            return None;
        }
        // More than one means the shards were not the same build. Print them
        // all rather than picking one: a sweep across mixed versions is a
        // different experiment, and the reader needs to see that it happened.
        Some(versions.iter().cloned().collect::<Vec<_>>().join(" | "))
    }

    // ── Scenario runners ──────────────────────────────────────────────────

    /// The cooperative deadline of one scenario, from now.
    #[must_use]
    pub fn scenario_deadline() -> Instant {
        Instant::now() + std::time::Duration::from_secs(SCENARIO_BUDGET_SECS)
    }

    /// Note the wall clock one cell took, and complain when it exhausted its
    /// budget. A cell that ran out of time reported whatever it had collected,
    /// which is not a published number.
    pub fn budget_note(started: Instant, deadline: Instant, unsound: &mut Vec<String>) -> String {
        let elapsed = started.elapsed();
        // Against the deadline itself, not the time since the cell began. The
        // deadline starts after provisioning. A cell with slow provisioning
        // but a clean collection must not be refused.
        if Instant::now() >= deadline {
            unsound.push(format!(
                "the {SCENARIO_BUDGET_SECS}s scenario budget was exhausted; this cell reports \
                 only what it had collected when the clock ran out"
            ));
        }
        format!("wall clock: {:.1}s", elapsed.as_secs_f64())
    }

    /// Poll every shard until `expected` executions of `cohort` are COMPLETED,
    /// or the deadline passes. Returns the per-shard completion counts.
    ///
    /// One connection per shard is opened **once** and reused for every poll.
    /// Reconnecting on each tick would put a connection storm on the same
    /// servers the measurement is running against — the observer changing what
    /// it observes.
    async fn wait_for_completions(
        cluster: &ShardCluster,
        cohort: &str,
        expected: usize,
        deadline: Instant,
    ) -> Vec<u64> {
        let mut conns = Vec::new();
        for shard in cluster.shard_ids() {
            conns.push(cluster.connect(shard).await);
        }
        loop {
            let mut per_shard = Vec::with_capacity(conns.len());
            for conn in &mut conns {
                per_shard.push(u64::try_from(completed_count(conn, cohort).await).unwrap_or(0));
            }
            let total: u64 = per_shard.iter().sum();
            if usize::try_from(total).unwrap_or(usize::MAX) >= expected
                || Instant::now() >= deadline
            {
                return per_shard;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }

    /// Append a note when the run could not drop its own databases.
    ///
    /// An operator who supplied a shared server then learns about the leftovers
    /// from the report, not from `\\l` a week later.
    pub fn with_teardown_note(mut notes: Vec<String>, report: &TeardownReport) -> Vec<String> {
        notes.extend(teardown_notes(report));
        notes
    }

    /// [`with_teardown_note`] with the commit probe notes before the
    /// teardown notes.
    fn with_probe_and_teardown_notes(
        probe: Vec<String>,
        mut notes: Vec<String>,
        report: &TeardownReport,
    ) -> Vec<String> {
        notes.extend(probe);
        with_teardown_note(notes, report)
    }

    fn shard_note(per_shard: &[u64]) -> String {
        let split: Vec<String> = per_shard
            .iter()
            .enumerate()
            .map(|(i, n)| format!("s{i}={n}"))
            .collect();
        format!("per-shard completions: {}", split.join(" "))
    }

    /// **Scenario (a).** Sustained workflows completed per second for the
    /// canonical 3-activity workflow, under a bounded closed loop.
    ///
    /// A warmup population runs through the identical loop first and is
    /// discarded. So pools are full, and the planner has statistics on a
    /// populated table. The headline is the middle-half rate over the measured
    /// population, which excludes the ramp-up and the drain-down tail.
    /// [`inflight_soundness`] stops a run the *harness* bounded from being
    /// published as a fact about the engine.
    ///
    /// # Errors
    ///
    /// Returns [`SkipReason`] when no Postgres could be provisioned.
    #[allow(
        clippy::too_many_lines,
        reason = "one measurement protocol, read top to bottom: provision, warm up, measure, \
                  collect, judge soundness, tear down. Splitting it into fragments would make \
                  the ordering constraints between those phases -- which are the whole \
                  correctness argument -- harder to audit, not easier."
    )]
    pub async fn run_throughput(
        shard_count: u32,
        census: super::TaskCensus,
    ) -> Result<ScenarioReport, SkipReason> {
        let scenario_started = Instant::now();
        let cluster = Box::pin(setup_shards(shard_count)).await?;
        let sharded = cluster.sharded_pool();
        let resident = Arc::new(ResidentCounts::default());
        let (registry, _observations) =
            build_registry_with_metrics(Arc::clone(&resident) as Arc<dyn MetricsRecorder>);
        let owner_mode =
            super::owner_mode_enabled(std::env::var(super::OWNER_MODE_ENV_VAR).ok().as_deref());
        if owner_mode {
            for shard in cluster.shard_ids() {
                let mut conn = cluster.connect(shard).await;
                autumn_harvest::decision_owner::enable_owner_mode(
                    &mut conn,
                    &autumn_harvest::decision_owner::EnableOwnerMode {
                        force: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("turn owner mode on");
            }
        }
        let fleet = start_fleet(&cluster, &sharded, &registry, &census);
        let deadline = scenario_deadline();
        let shards = cluster.shard_ids();
        if owner_mode {
            for shard in &shards {
                let mut conn = cluster.connect(*shard).await;
                wait_for_every_partition_owned(&mut conn).await;
            }
        }

        // Warmup: the same closed loop, at a fraction of the population, with
        // every completion discarded. Pools fill, statements are planned, the
        // planner sees real statistics.
        let inflight = super::inflight_target();
        let per_shard_total = super::measured_workflows_per_shard();
        let warm_per_shard = warmup_batch_for(per_shard_total);
        let warm_loops = run_closed_loop(
            &cluster,
            "warm",
            warm_per_shard,
            inflight,
            deadline,
            &census,
        )
        .await;
        let warm_drained: Vec<u64> = warm_loops
            .iter()
            .map(|l| u64::try_from(l.completed).unwrap_or(0))
            .collect();

        let resident_before = resident.settled_snapshot().await;
        reset_commit_probe();
        let loops = run_closed_loop(
            &cluster,
            "meas",
            per_shard_total,
            inflight,
            deadline,
            &census,
        )
        .await;
        let requested = per_shard_total * shards.len();

        // Completion instants come from the database clock (`completed_at`), so
        // the throughput headline carries no host-to-database skew term at all.
        let mut completions: Vec<Timestamp> = Vec::new();
        let mut per_shard = Vec::new();
        for shard in &shards {
            let mut conn = cluster.connect(*shard).await;
            let times = completion_times(&mut conn, "meas").await;
            per_shard.push(u64::try_from(times.len()).unwrap_or(0));
            completions.extend(times);
        }
        completions.sort_unstable();
        let completed = completions.len();

        // A slice pattern, not `.first()`. Diesel's query DSL is in scope
        // here, and `.first()` on a `Vec` overflows the trait solver. That is
        // the E0275 that `sharded_runtime_tests.rs` documents.
        let epoch = match completions.as_slice() {
            [first, ..] => Some(*first),
            [] => None,
        };
        let secs: Vec<f64> = epoch.map_or_else(Vec::new, |start| {
            completions
                .iter()
                .map(|t| {
                    #[allow(
                        clippy::cast_precision_loss,
                        reason = "a run lasts seconds; microsecond counts stay far below 2^53"
                    )]
                    {
                        autumn_harvest::time::num_microseconds(*t - start).unwrap_or(0) as f64 / 1e6
                    }
                })
                .collect()
        });

        let sustained = steady_state_throughput(&secs);
        let window_secs = steady_state_window(&secs).map(|(lo, hi)| hi - lo);

        // Per shard, and only over the window the headline is computed over.
        //
        // This expression holds two corrections. `steady_state_slice` keeps the
        // evidence to the middle-half window the rate uses. The drain-down
        // tail decays to zero by construction, so a whole-loop mean measures
        // the tail. The per-shard grouping is kept, not flattened. A mean over
        // every shard's samples lets three well-fed shards hide a starved one.
        let per_shard_flight: Vec<Option<f64>> = loops
            .iter()
            .map(|l| mean_inflight(steady_state_slice(&l.inflight_samples)))
            .collect();

        let mut unsound = throughput_soundness(requested, completed, &per_shard);
        unsound.extend(warmup_soundness(
            "throughput",
            warm_per_shard * shards.len(),
            &warm_drained,
        ));
        // Per shard on both sides: `inflight_samples` is the concatenation of
        // every shard's observations, so its mean is already a per-shard
        // population.
        unsound.extend(per_shard_inflight_soundness(inflight, &per_shard_flight));

        let probe_notes = commit_probe_report(&cluster, "meas").await;
        // The settling wait comes after the probe report, so the probe holds
        // no idle polls from it.
        let resident_after = resident.settled_snapshot().await;
        let resident_note = resident_note(&resident_before, &resident_after);
        let decision_note = decision_note(
            &resident_before,
            &resident_after,
            u64::try_from(completed).unwrap_or(0),
            u64::try_from(super::BENCH_ACTIVITIES.len() + 1).unwrap_or(0),
        );
        fleet.stop().await;
        let topology = cluster.topology;
        let host_note = cluster.host_layout().note();
        drop(sharded);
        let teardown = cluster.teardown_with_stats(BenchScenario::Throughput).await;
        let wall_clock_note = budget_note(scenario_started, deadline, &mut unsound);

        #[allow(
            clippy::cast_precision_loss,
            reason = "completion counts here are far below 2^53"
        )]
        let completed_metric = completed as f64;
        Ok(ScenarioReport {
            scenario: BenchScenario::Throughput,
            shards: shard_count,
            metrics: vec![
                Metric::new(
                    "workflows_per_sec",
                    if unsound.is_empty() { sustained } else { None },
                ),
                Metric::new("measured_window_secs", window_secs),
                Metric::new("completions", Some(completed_metric)),
            ],
            notes: with_probe_and_teardown_notes(
                probe_notes,
                vec![
                    shard_note(&per_shard),
                    format!("topology: {}", topology.as_str()),
                    host_note,
                    resident_note,
                    decision_note,
                    format!("owner mode: {}", if owner_mode { "on" } else { "off" }),
                    format!(
                        "closed loop: {inflight} workflows in flight per shard, {requested} \
                         measured completions, warmup population {}",
                        warm_per_shard * shards.len()
                    ),
                    format!(
                        "mean in-flight population per shard against a target of {inflight}: {}",
                        per_shard_flight
                            .iter()
                            .map(|m| m.map_or_else(
                                || "n/a".to_owned(),
                                |mean| format!("{mean:.1}")
                            ))
                            .collect::<Vec<_>>()
                            .join(", "),
                    ),
                    "the headline is the middle-half rate: the ramp-up and the drain-down tails \
                     are excluded, so it is a sustained rate rather than an average over a \
                     changing queue depth"
                        .to_owned(),
                    "a closed loop is latency-bound: this rate is the in-flight population \
                     divided by the workflow latency, not the shard's capacity. The capacity \
                     scenario measures capacity"
                        .to_owned(),
                    wall_clock_note,
                ],
                &teardown,
            ),
            unsound,
        })
    }

    /// What one shard's closed loop observed.
    struct LoopOutcome {
        /// How many workflows the feeder actually started on this shard.
        started: usize,
        /// How many of them the engine completed before the loop ended.
        completed: usize,
        /// The in-flight population sampled once per feeder cycle.
        inflight_samples: Vec<usize>,
    }

    /// Run the bounded closed loop on every shard concurrently: hold
    /// [`THROUGHPUT_INFLIGHT_PER_SHARD`] workflows in flight, topping the
    /// population up as runs complete, until `per_shard` have completed.
    async fn run_closed_loop(
        cluster: &ShardCluster,
        cohort: &str,
        per_shard: usize,
        inflight: usize,
        deadline: Instant,
        census: &super::TaskCensus,
    ) -> Vec<LoopOutcome> {
        // A `JoinSet`, not loose `JoinHandle`s (PR #1282). If one shard's loop
        // panics, the `expect` below unwinds. Dropping loose handles would
        // then DETACH the siblings. They would keep inserting rows and holding
        // connections until the 900s deadline, while later cells of the sweep
        // are being measured. Dropping a `JoinSet` aborts what it owns, so the
        // containment in `benches/e2e_bench.rs` actually contains.
        //
        // Each task also holds a `census` guard. Dropping the `JoinSet` on a
        // forced abort only requests cancellation, same as `Fleet`'s
        // handles. The caller needs the same way to learn once the feeder
        // connections these tasks own have actually closed.
        //
        // Results come back in completion order. So each task carries its
        // shard index, and the outcomes return in shard order. Every per-shard
        // verdict downstream is reported against a shard number.
        let mut tasks = tokio::task::JoinSet::new();
        for (idx, shard) in cluster.shard_ids().into_iter().enumerate() {
            let url = cluster.urls[&shard].clone();
            let cohort = cohort.to_owned();
            let guard = census.enter();
            tasks.spawn(async move {
                let _guard = guard;
                (
                    idx,
                    closed_loop_on_shard(&url, shard, &cohort, per_shard, inflight, deadline).await,
                )
            });
        }
        let mut indexed = Vec::new();
        while let Some(joined) = tasks.join_next().await {
            indexed.push(joined.expect("closed-loop shard task"));
        }
        indexed.sort_by_key(|(idx, _)| *idx);
        indexed.into_iter().map(|(_, outcome)| outcome).collect()
    }

    async fn closed_loop_on_shard(
        url: &str,
        shard: ShardId,
        cohort: &str,
        total: usize,
        inflight: usize,
        deadline: Instant,
    ) -> LoopOutcome {
        let mut observer = <AsyncPgConnection as AsyncConnection>::establish(url)
            .await
            .expect("connect the closed-loop observer");
        let mut feeders = Vec::with_capacity(FEEDER_CONNECTIONS_PER_SHARD);
        for _ in 0..FEEDER_CONNECTIONS_PER_SHARD {
            feeders.push(
                <AsyncPgConnection as AsyncConnection>::establish(url)
                    .await
                    .expect("connect a closed-loop feeder"),
            );
        }

        let mut started = 0_usize;
        let mut inflight_samples = Vec::new();
        // Reported so the caller can verify a warmup population actually
        // drained rather than merely timing out (see `warmup_soundness`).
        let mut completed;
        started += start_batch(&mut feeders, shard, cohort, started, total.min(inflight)).await;

        loop {
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            completed = usize::try_from(completed_count(&mut observer, cohort).await).unwrap_or(0);
            inflight_samples.push(started.saturating_sub(completed));
            if completed >= total || Instant::now() >= deadline {
                break;
            }
            let want = total.min(completed + inflight);
            if want > started {
                started += start_batch(&mut feeders, shard, cohort, started, want - started).await;
            }
        }
        LoopOutcome {
            started,
            completed,
            inflight_samples,
        }
    }

    /// Start `count` workflows, spread across the shard's feeder connections so
    /// the harness is not the bottleneck.
    async fn start_batch(
        feeders: &mut [AsyncPgConnection],
        shard: ShardId,
        cohort: &str,
        first_index: usize,
        count: usize,
    ) -> usize {
        if count == 0 {
            return 0;
        }
        let lanes = feeders.len();
        let futures = feeders.iter_mut().enumerate().map(|(lane, conn)| {
            let indices: Vec<usize> = (0..count)
                .filter(|i| i % lanes == lane)
                .map(|i| first_index + i)
                .collect();
            async move {
                for i in indices {
                    let exec_id = ExecutionId::new_for_shard(shard);
                    let workflow_id = format!("{cohort}-s{}-{i}", shard.as_i32());
                    start_or_load_workflow_execution(
                        conn,
                        start_params(exec_id, BENCH_WORKFLOW, &workflow_id),
                        None,
                    )
                    .await
                    .expect("closed-loop start");
                }
            }
        });
        futures::future::join_all(futures).await;
        count
    }

    /// Start `count` workflows per shard at `per_shard_rate` starts/sec, and
    /// report `(execution ids, wall clock elapsed)`.
    async fn paced_seed(
        cluster: &ShardCluster,
        workflow_name: &str,
        cohort: &str,
        count: usize,
        per_shard_rate: f64,
        deadline: Instant,
        census: &super::TaskCensus,
    ) -> (Vec<ExecutionId>, std::time::Duration) {
        let period = std::time::Duration::from_secs_f64(1.0 / per_shard_rate);
        let started = Instant::now();
        // `JoinSet` for the same reason as `run_closed_loop`: a panic in one
        // shard's seeder must not detach its siblings onto the rest of the sweep.
        // Each task also holds a `census` guard, for the same reason
        // `run_closed_loop`'s does. A forced abort only requests the
        // `JoinSet`'s cancellation. The caller needs a way to learn once
        // this task's own connection has actually closed.
        let mut tasks = tokio::task::JoinSet::new();
        for shard in cluster.shard_ids() {
            let url = cluster.urls[&shard].clone();
            let workflow_name = workflow_name.to_owned();
            let cohort = cohort.to_owned();
            let guard = census.enter();
            tasks.spawn(async move {
                let _guard = guard;
                let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&url)
                    .await
                    .expect("connect for paced seeding");
                let mut ids = Vec::with_capacity(count);
                let mut ticker = tokio::time::interval(period);
                // `Delay`, not `Burst`: a catch-up burst after a slow start would hide
                // exactly the saturation `pacing_verdict` exists to detect.
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                for i in 0..count {
                    if Instant::now() >= deadline {
                        break;
                    }
                    ticker.tick().await;
                    let exec_id = ExecutionId::new_for_shard(shard);
                    let workflow_id = format!("{cohort}-s{}-{i}", shard.as_i32());
                    start_or_load_workflow_execution(
                        &mut conn,
                        start_params(exec_id, &workflow_name, &workflow_id),
                        None,
                    )
                    .await
                    .expect("paced seed");
                    ids.push(exec_id);
                }
                ids
            });
        }
        let mut all = Vec::new();
        while let Some(joined) = tasks.join_next().await {
            all.extend(joined.expect("paced seed task"));
        }
        (all, started.elapsed())
    }

    /// **Scenario (b).** Activity dispatch latency, schedule -> handler start.
    ///
    /// Paced deliberately below saturation: under a saturated queue this
    /// measurement is the backlog depth, not the dispatch path.
    /// [`Pacing::Saturated`] marks a run where the box could not hold the pace,
    /// and the cell is then not published.
    ///
    /// # Errors
    ///
    /// Returns [`SkipReason`] when no Postgres could be provisioned.
    #[allow(
        clippy::too_many_lines,
        reason = "one measurement protocol, read top to bottom: provision, warm up, measure, \
                  collect, judge soundness, tear down. Splitting it into fragments would make \
                  the ordering constraints between those phases -- which are the whole \
                  correctness argument -- harder to audit, not easier."
    )]
    pub async fn run_dispatch_latency(
        shard_count: u32,
        census: super::TaskCensus,
    ) -> Result<ScenarioReport, SkipReason> {
        let scenario_started = Instant::now();
        let cluster = Box::pin(setup_shards(shard_count)).await?;
        let sharded = cluster.sharded_pool();
        let (registry, observations) = build_registry();
        let fleet = start_fleet(&cluster, &sharded, &registry, &census);
        let deadline = scenario_deadline();
        let shards = cluster.shard_ids();

        // Probe the host-to-database offset BEFORE the window as well as after
        // it. An offset measured only afterwards is not the one in effect
        // during the samples.
        let mut offsets_before = Vec::new();
        for shard in &shards {
            let mut conn = cluster.connect(*shard).await;
            offsets_before.push(clock_offset_ms(&mut conn).await);
        }

        let warm_per_shard = warmup_batch_for(DISPATCH_WORKFLOWS_PER_SHARD);
        for shard in &shards {
            seed_workflows(&cluster, *shard, BENCH_WORKFLOW, "warm", warm_per_shard).await;
        }
        let warm_drained =
            wait_for_completions(&cluster, "warm", warm_per_shard * shards.len(), deadline).await;

        reset_commit_probe();
        let (paced_ids, elapsed) = paced_seed(
            &cluster,
            BENCH_WORKFLOW,
            "meas",
            DISPATCH_WORKFLOWS_PER_SHARD,
            PACED_STARTS_PER_SEC_PER_SHARD,
            deadline,
            &census,
        )
        .await;
        let requested = paced_ids.len();
        let per_shard = wait_for_completions(&cluster, "meas", requested, deadline).await;

        #[allow(clippy::cast_precision_loss, reason = "start counts are small")]
        // `interval`'s first tick fires immediately, so n starts span n-1
        // periods. Dividing by n would overstate the achieved rate and bias the
        // one gate that protects this scenario in the optimistic direction.
        let achieved = (requested.saturating_sub(1)) as f64 / elapsed.as_secs_f64();
        let target = PACED_STARTS_PER_SEC_PER_SHARD * f64::from(shard_count);

        // FIRST-wins, matching the signal path's discipline. `collect()` into a
        // map is last-wins. A re-delivered task row (a heartbeat-lease reclaim,
        // a capability release) would then sample the whole re-delivery delay.
        // That silently inflates the tail. Duplicates are counted instead, and
        // reported.
        let mut starts: BTreeMap<Uuid, Timestamp> = BTreeMap::new();
        let mut redispatched = 0_usize;
        for (task_id, started) in observations.activity_starts() {
            if starts.insert(task_id, started).is_some() {
                redispatched += 1;
                let earliest = starts
                    .get(&task_id)
                    .copied()
                    .map_or(started, |existing| existing.min(started));
                starts.insert(task_id, earliest);
            }
        }

        let mut samples: Vec<(Timestamp, f64)> = Vec::new();
        let mut negative = 0_usize;
        let mut missing_created_at = 0_usize;
        let mut offsets = Vec::new();
        for shard in &shards {
            let mut conn = cluster.connect(*shard).await;
            offsets.push(clock_offset_ms(&mut conn).await);
            let rows = diesel::sql_query(
                "SELECT q.id, q.created_at FROM harvest_task_queue q \
                 JOIN harvest_workflow_executions e ON e.id = q.workflow_exec_id \
                 WHERE q.task_type = 'activity' AND e.workflow_id LIKE 'meas-%'",
            )
            .load::<TaskCreatedRow>(&mut conn)
            .await
            .expect("load bench activity task rows");
            for row in rows {
                let Some(created_at) = row.created_at else {
                    missing_created_at += 1;
                    continue;
                };
                if let Some(started) = starts.get(&row.id) {
                    #[allow(
                        clippy::cast_precision_loss,
                        reason = "dispatch latencies are milliseconds, far below 2^53 microseconds"
                    )]
                    let ms = autumn_harvest::time::num_microseconds(*started - created_at)
                        .unwrap_or(0) as f64
                        / 1000.0;
                    if ms < 0.0 {
                        negative += 1;
                    }
                    samples.push((created_at, ms));
                }
            }
        }
        samples.sort_by_key(|a| a.0);
        let ordered: Vec<f64> = samples.iter().map(|(_, ms)| *ms).collect();
        let kept = measured_samples(&ordered);
        let dispatch = LatencyStats::from_samples(kept);

        let mut unsound = latency_soundness(dispatch.count, negative, missing_created_at);
        unsound.extend(warmup_soundness(
            "dispatch",
            warm_per_shard * shards.len(),
            &warm_drained,
        ));
        unsound.extend(clock_offset_soundness(
            &offsets_before,
            &offsets,
            dispatch.p50_ms,
        ));
        unsound.extend(dispatch_population_soundness(
            BENCH_ACTIVITIES.len() * requested,
            samples.len(),
            redispatched,
            observations.unrecorded_dispatches(),
        ));
        let completed = usize::try_from(per_shard.iter().sum::<u64>()).unwrap_or(0);
        unsound.extend(throughput_soundness(requested, completed, &per_shard));
        if pacing_verdict(target, achieved) == Pacing::Saturated {
            unsound.push(format!(
                "paced at {target:.1} starts/s but only achieved {achieved:.1}/s: this is a \
                 measurement of queueing, not of dispatch"
            ));
        }

        let probe_notes = commit_probe_report(&cluster, "meas").await;
        fleet.stop().await;
        let topology = cluster.topology;
        let host_note = cluster.host_layout().note();
        drop(sharded);
        let teardown = cluster
            .teardown_with_stats(BenchScenario::DispatchLatency)
            .await;

        // NOT sorted (PR #1282). `offsets_before` is in shard order, and the
        // notes render both lists per shard. Sorting this one decouples the
        // two. It can contradict the shard-specific drift reason that
        // `clock_offset_soundness` produced from the same pair.
        let wall_clock_note = budget_note(scenario_started, deadline, &mut unsound);
        let publish = unsound.is_empty();
        #[allow(
            clippy::cast_precision_loss,
            reason = "sample counts here are far below 2^53"
        )]
        let samples_metric = dispatch.count as f64;
        Ok(ScenarioReport {
            scenario: BenchScenario::DispatchLatency,
            shards: shard_count,
            metrics: vec![
                Metric::new("p50_ms", publish.then_some(dispatch.p50_ms)),
                Metric::new("p99_ms", publish.then_some(dispatch.p99_ms)),
                Metric::new("samples", Some(samples_metric)),
                Metric::new("achieved_starts_per_sec", Some(achieved)),
            ],
            notes: with_probe_and_teardown_notes(
                probe_notes,
                vec![
                    shard_note(&per_shard),
                    format!("topology: {}", topology.as_str()),
                    host_note,
                    format!("target pace: {target:.1} workflow starts/s"),
                    format!(
                        "host-to-database clock offset before the window: {} ms (per shard, \
                         median of 7 probes)",
                        offsets_before
                            .iter()
                            .map(|o| format!("{o:+.3}"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    format!(
                        "host-to-database clock offset after the window: {} ms",
                        offsets
                            .iter()
                            .map(|o| format!("{o:+.3}"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    format!(
                        "{redispatched} re-dispatched task row(s); \
                         {} dispatch(es) recorded no task id",
                        observations.unrecorded_dispatches()
                    ),
                    wall_clock_note,
                ],
                &teardown,
            ),
            unsound,
        })
    }

    /// Signal every execution, **one paced sender per shard**, concurrently.
    ///
    /// Returns the per-execution send instants, the achieved rate for each
    /// shard, and how many requests did not return 200.
    ///
    /// One sender per shard, not one over a flattened list, is the whole point
    /// (PR #1282). A single sender walks a shard-by-shard list at the
    /// aggregate rate. It drives shard 0 at `8 * shards` signals/sec while its
    /// peers sit idle, then moves on to shard 1. The aggregate pacing check
    /// still passes. But the multi-shard percentiles are those of one
    /// *saturated* shard, not of the unsaturated sweep the page describes.
    /// [`per_shard_pacing_verdict`] checks the per-shard rates returned here.
    /// So that failure mode is caught, not averaged away.
    async fn paced_signals(
        addr: std::net::SocketAddr,
        by_shard: &[Vec<ExecutionId>],
        deadline: Instant,
    ) -> (Vec<(ExecutionId, Instant)>, Vec<f64>, usize) {
        let period = std::time::Duration::from_secs_f64(1.0 / PACED_STARTS_PER_SEC_PER_SHARD);
        // `JoinSet` and shard indexes for the same reasons as `run_closed_loop`.
        // `achieved_per_shard` is reported and gated per shard. Completion
        // order would mislabel which shard missed its pace.
        let mut tasks = tokio::task::JoinSet::new();
        for (idx, ids) in by_shard.iter().enumerate() {
            let ids = ids.clone();
            tasks.spawn(async move {
                let mut ticker = tokio::time::interval(period);
                // `Delay`, not `Burst`: a catch-up burst after a slow send
                // would hide the saturation the verdict exists to detect.
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let started = Instant::now();
                let mut sent = Vec::with_capacity(ids.len());
                let mut failures = 0_usize;
                for exec_id in ids {
                    if Instant::now() >= deadline {
                        break;
                    }
                    ticker.tick().await;
                    let (sent_at, status) =
                        send_signal_over_http(addr, exec_id, BENCH_SIGNAL).await;
                    if status != Some(200) {
                        failures += 1;
                    }
                    sent.push((exec_id, sent_at));
                }
                // `interval`'s first tick fires immediately, so n sends span
                // n-1 periods. Dividing by n would overstate the achieved rate
                // and bias this gate towards a pass.
                #[allow(
                    clippy::cast_precision_loss,
                    reason = "signal counts here are far below 2^53"
                )]
                let achieved = (sent.len().saturating_sub(1)) as f64
                    / started.elapsed().as_secs_f64().max(f64::MIN_POSITIVE);
                (idx, sent, achieved, failures)
            });
        }
        let mut indexed = Vec::with_capacity(by_shard.len());
        while let Some(joined) = tasks.join_next().await {
            indexed.push(joined.expect("paced signal task"));
        }
        indexed.sort_by_key(|(idx, _, _, _)| *idx);
        let mut all_sent = Vec::new();
        let mut achieved_per_shard = Vec::with_capacity(by_shard.len());
        let mut failures = 0_usize;
        for (_, sent, achieved, shard_failures) in indexed {
            all_sent.extend(sent);
            achieved_per_shard.push(achieved);
            failures += shard_failures;
        }
        (all_sent, achieved_per_shard, failures)
    }

    /// **Scenario (c).** Signal round-trip: HTTP request sent -> the workflow's
    /// own code resumes past `wait_for_signal`.
    ///
    /// Both ends are read from one monotonic clock in one process, so this
    /// number carries no clock-skew term.
    ///
    /// # Errors
    ///
    /// Returns [`SkipReason`] when no Postgres could be provisioned.
    #[allow(
        clippy::too_many_lines,
        reason = "one measurement protocol, read top to bottom: provision, warm up, measure, \
                  collect, judge soundness, tear down. Splitting it into fragments would make \
                  the ordering constraints between those phases -- which are the whole \
                  correctness argument -- harder to audit, not easier."
    )]
    pub async fn run_signal_roundtrip(
        shard_count: u32,
        census: super::TaskCensus,
    ) -> Result<ScenarioReport, SkipReason> {
        let scenario_started = Instant::now();
        let cluster = Box::pin(setup_shards(shard_count)).await?;
        let sharded = cluster.sharded_pool();
        let (registry, observations) = build_registry();
        let fleet = start_fleet(&cluster, &sharded, &registry, &census);
        let deadline = scenario_deadline();
        let shards = cluster.shard_ids();

        let server = match spawn_signal_server(sharded.clone(), census).await {
            Ok(server) => server,
            Err(e) => {
                // Tear down before returning. `ShardCluster` has no `Drop`,
                // because dropping databases is async. An early return that
                // skips this leaves freshly migrated databases on the
                // operator's server.
                fleet.stop().await;
                drop(sharded);
                let _ = cluster.teardown().await;
                return Err(SkipReason(format!("bind the signal endpoint: {e}")));
            }
        };

        let warm_per_shard = warmup_batch_for(SIGNAL_WORKFLOWS_PER_SHARD);
        // Kept GROUPED BY SHARD, not flattened. One paced sender over a flat
        // list saturates one shard at a time. See `paced_signals`.
        let mut warm_by_shard: Vec<Vec<ExecutionId>> = Vec::new();
        let mut measured_by_shard: Vec<Vec<ExecutionId>> = Vec::new();
        for shard in &shards {
            warm_by_shard.push(
                seed_workflows(
                    &cluster,
                    *shard,
                    BENCH_SIGNAL_WORKFLOW,
                    "warm",
                    warm_per_shard,
                )
                .await,
            );
            measured_by_shard.push(
                seed_workflows(
                    &cluster,
                    *shard,
                    BENCH_SIGNAL_WORKFLOW,
                    "meas",
                    SIGNAL_WORKFLOWS_PER_SHARD,
                )
                .await,
            );
        }
        let warm_count: usize = warm_by_shard.iter().map(Vec::len).sum();
        let measured_count: usize = measured_by_shard.iter().map(Vec::len).sum();
        let total = warm_count + measured_count;

        // Every run must be genuinely parked before its signal, or the sample
        // includes the workflow's own first dispatch instead of the round trip.
        //
        // The readiness signal is the handler reaching `wait_for_signal`, not
        // anything in the task queue. Parking a workflow task leaves the row in
        // `RUNNING` and clears only `wake_requested` (see
        // `queue::park_workflow_task`). So a parked population never satisfies
        // "no RUNNING workflow tasks". A wait for it would burn the whole
        // scenario budget and then measure nothing.
        while observations.parked_count() < total && Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let parked = observations.parked_count();
        // `record_parked` runs on entry to the handler. The suspension commits
        // a moment later. Settle generously: the residual window is
        // sub-millisecond, and this is seconds. "Known limitations" in
        // `docs/benchmarks.md` states the window.
        tokio::time::sleep(SIGNAL_PARK_SETTLE).await;

        // Warmup cohort: signalled through the identical path, and every sample
        // discarded. Separate cohorts, not one trimmed list, keep every warmup
        // sample out of the published percentiles by construction.
        paced_signals(server.addr, &warm_by_shard, deadline).await;
        let warm_drained = wait_for_completions(&cluster, "warm", warm_count, deadline).await;

        let (sent, achieved_per_shard, failures) =
            paced_signals(server.addr, &measured_by_shard, deadline).await;
        let achieved: f64 = achieved_per_shard.iter().sum();

        let per_shard = wait_for_completions(&cluster, "meas", measured_count, deadline).await;

        let mut samples: Vec<(Instant, f64)> = Vec::new();
        let mut unobserved = 0_usize;
        for (exec_id, sent_at) in &sent {
            match observations.signal_observation(exec_id.as_uuid()) {
                Some(observed) => {
                    let ms = observed.saturating_duration_since(*sent_at).as_secs_f64() * 1000.0;
                    samples.push((*sent_at, ms));
                }
                None => unobserved += 1,
            }
        }
        samples.sort_by_key(|(sent_at, _)| *sent_at);
        let ordered: Vec<f64> = samples.iter().map(|(_, ms)| *ms).collect();
        let roundtrip = LatencyStats::from_samples(&ordered);

        let mut unsound = latency_soundness(roundtrip.count, 0, 0);
        unsound.extend(warmup_soundness("signal", warm_count, &warm_drained));
        if parked < total {
            unsound.push(format!(
                "only {parked} of {total} workflows had parked on the signal before signalling \
                 began"
            ));
        }
        if failures > 0 {
            unsound.push(format!("{failures} signal request(s) did not return 200"));
        }
        if unobserved > 0 {
            unsound.push(format!(
                "{unobserved} signalled workflow(s) never recorded an observation"
            ));
        }
        if sent.len() < measured_count {
            unsound.push(format!(
                "the scenario budget ran out after {} of {measured_count} signals",
                sent.len(),
            ));
        }
        let completed = usize::try_from(per_shard.iter().sum::<u64>()).unwrap_or(0);
        unsound.extend(throughput_soundness(sent.len(), completed, &per_shard));
        if per_shard_pacing_verdict(PACED_STARTS_PER_SEC_PER_SHARD, &achieved_per_shard)
            == Pacing::Saturated
        {
            unsound.push(format!(
                "paced at {PACED_STARTS_PER_SEC_PER_SHARD:.1} signals/s per shard but achieved \
                 {}/s — every shard must hold the pace, or these percentiles describe a \
                 saturated shard rather than the sweep",
                achieved_per_shard
                    .iter()
                    .map(|a| format!("{a:.1}"))
                    .collect::<Vec<_>>()
                    .join(", "),
            ));
        }

        server.stop();
        fleet.stop().await;
        let topology = cluster.topology;
        let host_note = cluster.host_layout().note();
        drop(sharded);
        let teardown = cluster
            .teardown_with_stats(BenchScenario::SignalRoundtrip)
            .await;
        let wall_clock_note = budget_note(scenario_started, deadline, &mut unsound);

        let publish = unsound.is_empty();
        #[allow(
            clippy::cast_precision_loss,
            reason = "sample counts here are far below 2^53"
        )]
        let samples_metric = roundtrip.count as f64;
        Ok(ScenarioReport {
            scenario: BenchScenario::SignalRoundtrip,
            shards: shard_count,
            metrics: vec![
                Metric::new("p50_ms", publish.then_some(roundtrip.p50_ms)),
                Metric::new("p99_ms", publish.then_some(roundtrip.p99_ms)),
                Metric::new("samples", Some(samples_metric)),
                Metric::new("achieved_signals_per_sec", Some(achieved)),
            ],
            notes: with_teardown_note(
                vec![
                    shard_note(&per_shard),
                    format!("topology: {}", topology.as_str()),
                    host_note,
                    format!(
                        "target pace: {PACED_STARTS_PER_SEC_PER_SHARD:.1} signals/s per shard, \
                         one paced sender per shard running concurrently; achieved {}/s",
                        achieved_per_shard
                            .iter()
                            .map(|a| format!("{a:.1}"))
                            .collect::<Vec<_>>()
                            .join(", "),
                    ),
                    format!(
                        "{measured_count} measured signals after a discarded warmup cohort of \
                         {warm_count}"
                    ),
                    wall_clock_note,
                ],
                &teardown,
            ),
            unsound,
        })
    }
}
