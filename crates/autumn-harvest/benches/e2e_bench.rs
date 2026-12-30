//! End-to-end benchmark suite (issue #941).
//!
//! Four scenarios at three shard counts, producing the numbers published in
//! `docs/benchmarks.md`:
//!
//! | scenario | headline |
//! |:--|:--|
//! | `throughput` | sustained workflows completed/sec for a canonical 3-activity workflow |
//! | `dispatch_latency` | activity schedule -> handler start, p50/p99 |
//! | `signal_roundtrip` | HTTP signal -> the workflow observes it, p50/p99 |
//! | `replay_throughput` | events/sec over the issue #135 10 001-event history |
//!
//! Two opt-in capacity arms run only when `HARVEST_BENCH_SCENARIOS` names
//! them, or names `capacity` for both:
//!
//! | scenario | headline |
//! |:--|:--|
//! | `capacity_noop` | the highest offered start rate a shard sustains, zero-activity workflow |
//! | `capacity_canonical` | the same, for the canonical 3-activity workflow |
//!
//! A capacity cell starts worker processes. Each one is this binary again,
//! run with `HARVEST_BENCH_CAPACITY_CHILD` set.
//!
//! # Running
//!
//! ```text
//! # The documented one command (brings up the compose topology, runs the
//! # whole matrix, tears it down again):
//! cargo xtask bench run
//!
//! # Directly, against an already-running topology (one admin URL per shard):
//! HARVEST_BENCH_SHARD_URLS=postgres://...:55432/postgres,postgres://...:55433/postgres \
//!   cargo bench -p autumn-harvest --features db,testing --bench e2e_bench
//!
//! # Against a single server (every "shard" is a database on it — cheaper, but
//! # the shard sweep is then not a scale-out measurement):
//! HARVEST_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo bench -p autumn-harvest --features db,testing --bench e2e_bench
//!
//! # Compare this run against the published baselines at the documented
//! # tolerance and print a per-number verdict:
//! HARVEST_BENCH_CHECK=1 cargo xtask bench run
//! ```
//!
//! With none of those and no Docker daemon, the suite prints a skip notice and
//! exits 0. `cargo bench` on a laptop without Postgres is not a failure.
//!
//! # Why not criterion
//!
//! Every scenario here is destructive and stateful: a drained queue, a consumed
//! signal, a completed execution. Criterion's statistical machinery re-runs the
//! measured closure thousands of times, which for all three database scenarios
//! would end up timing an empty queue. Same reason `benches/claim_bench.rs`
//! (issue #786) is hand-rolled. Replay is the one criterion-shaped scenario.
//! `benches/replay_bench.rs` still benches it that way. This suite reports its
//! throughput from the *same* history builder, so the two cannot drift.
//!
//! A partial run is a first-class mode. `HARVEST_BENCH_SCENARIOS` and
//! `HARVEST_BENCH_SHARDS` narrow the matrix. A reader who reproduces one
//! published headline need not run all twelve cells.
//!
//! # Scope
//!
//! This benchmark **measures**; it does not tune, and it gates nothing. Issue
//! #941 puts CI-gated end-to-end regression budgets explicitly out of scope, and
//! `tests/integration/benchmarks_docs.rs` asserts that no CI manifest row runs
//! any scenario here. The component-level complement — the claim/enqueue path
//! and the only performance gate CI does run — is issue #786's
//! `benches/claim_bench.rs` and `docs/performance.md`.

// `benches/replay_bench.rs` (the history builder) and the docs-drift guard share
// this harness. So the published numbers, the #135 budget bench and the doc use
// one definition. A shared harness lives under `tests/` in this repo (see
// `claim_bench_support.rs`, issue #786).
#[path = "../tests/integration/capacity_bench_support.rs"]
mod capacity_bench_support;
#[path = "../tests/integration/claim_bench_support.rs"]
mod claim_bench_support;
#[path = "../tests/integration/e2e_bench_support.rs"]
mod e2e_bench_support;
#[path = "../tests/integration/pg_stats_snapshot.rs"]
mod pg_stats_snapshot;

use e2e_bench_support::{
    BenchScenario, CELL_HARD_TIMEOUT_SECS, CENSUS_CLEAR_TIMEOUT_SECS, CHECK_ENV_VAR, CellOutcome,
    Metric, PUBLISHED_BASELINES, REPLAY_CONTROL_DRIFT_PCT, REPRO_TOLERANCE_PCT, ReproVerdict,
    SCENARIO_FILTER_ENV_VAR, SHARD_COUNTS, SHARD_FILTER_ENV_VAR, ScenarioReport, TaskCensus,
    await_cell, baseline_for, relative_error_pct, render_matrix, render_value,
    replay_control_drift_pct, repro_verdict, selected_scenarios, selected_shard_counts,
    unknown_scenario_ids, unknown_shard_counts, wait_for_census_to_clear,
};

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build the benchmark runtime");
    // A capacity cell runs this binary again as a worker process.
    let spec = match capacity_bench_support::db::child_spec_from_env() {
        Ok(spec) => spec,
        Err(reason) => {
            // A broken child must never run the benchmark itself.
            eprintln!("worker process: {reason}");
            std::process::exit(2);
        }
    };
    if let Some(spec) = spec {
        let code = runtime.block_on(capacity_bench_support::db::run_worker_child(spec));
        // Exit at once. A blocked stdin reader must not hold the process.
        std::process::exit(code);
    }
    runtime.block_on(run());
}

async fn run() {
    println!("# Harvest end-to-end benchmark run (issue #941)\n");

    let scenario_filter = std::env::var(SCENARIO_FILTER_ENV_VAR).ok();
    let shard_filter = std::env::var(SHARD_FILTER_ENV_VAR).ok();
    let unknown = unknown_scenario_ids(scenario_filter.as_deref());
    if !unknown.is_empty() {
        println!(
            "\n> `{SCENARIO_FILTER_ENV_VAR}` names no such scenario: {}. Known scenarios: {}.\n",
            unknown.join(", "),
            BenchScenario::known()
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    let unknown_shards = unknown_shard_counts(shard_filter.as_deref());
    if !unknown_shards.is_empty() {
        println!(
            "\n> `{SHARD_FILTER_ENV_VAR}` names no published shard count: {}. This matrix \
             publishes {}.\n",
            unknown_shards.join(", "),
            SHARD_COUNTS
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    let scenarios = selected_scenarios(scenario_filter.as_deref());
    let shard_counts = selected_shard_counts(shard_filter.as_deref());

    let mut reports: Vec<ScenarioReport> = Vec::new();
    for shards in shard_counts {
        for scenario in scenarios.iter().copied() {
            if let Some(report) = run_cell(scenario, shards).await {
                reports.push(report);
            }
        }
    }

    if reports.is_empty() {
        println!(
            "\nNo scenario ran. Set `HARVEST_BENCH_SHARD_URLS` (see \
             `benchmarks/docker-compose.yml`) or `HARVEST_TEST_DATABASE_URL`, or start a \
             Docker daemon, and run again.\n"
        );
        return;
    }

    // After the sweep, not before: the Postgres version is known only after
    // provisioning. On the testcontainer path no environment variable holds it.
    print_environment(
        reports
            .iter()
            .any(|r| matches!(r.scenario, BenchScenario::Capacity(_))),
    );

    println!("\n## Results\n");
    println!("{}", render_matrix(&reports));

    println!("\n## Notes\n");
    for report in &reports {
        println!(
            "### `{}` at {} shard(s)\n",
            report.scenario.as_str(),
            report.shards
        );
        for note in &report.notes {
            println!("* {note}");
        }
        if report.is_sound() {
            println!("* sound: every published number on this row rests on a measured sample");
        } else {
            for reason in &report.unsound {
                println!("* **not published**: {reason}");
            }
        }
        println!();
    }

    if std::env::var(CHECK_ENV_VAR).is_ok() {
        print_reproduction_check(&reports);
    }

    print_replay_control(&reports);
    print_shard_scaling(&reports);

    let unsound: Vec<String> = reports
        .iter()
        .filter(|r| !r.is_sound())
        .map(|r| format!("{}@{}", r.scenario.as_str(), r.shards))
        .collect();
    if unsound.is_empty() {
        println!("\nEvery scenario reported sound.\n");
    } else {
        println!(
            "\n**Unsound scenarios (not publishable): {}**\n",
            unsound.join(", ")
        );
    }
}

/// Run one scenario at one shard count, reporting a sound result if there is
/// one and printing a notice otherwise.
///
/// Each cell runs in its own task, so a panic in one becomes a `JoinError`
/// rather than unwinding out of `main`. Without this, one database error
/// aborts the whole sweep and discards every cell already measured. It also
/// skips teardown for the databases the remaining cells would have created.
///
/// `await_cell` adds a hard wall-clock ceiling on top. `SCENARIO_BUDGET_SECS`
/// is only a *cooperative* deadline; the scenario checks it between its own
/// awaits, and only starts counting after `setup_shards` returns. A wedged
/// database can otherwise park this await forever (issue #1288).
/// `await_cell`'s own ceiling is `CELL_HARD_TIMEOUT_SECS`, wider than the
/// scenario's own budget: it also has to cover provisioning and teardown,
/// which run outside that cooperative deadline. A timed-out cell's databases
/// are not dropped here; the next run's stale-database sweep reclaims them.
async fn run_cell(scenario: BenchScenario, shards: u32) -> Option<ScenarioReport> {
    eprintln!("==> {} at {shards} shard(s)", scenario.as_str());
    let census = TaskCensus::new();
    let handle = tokio::spawn(run_scenario(scenario, shards, census.clone()));
    let outcome = await_cell(
        handle,
        std::time::Duration::from_secs(CELL_HARD_TIMEOUT_SECS),
    )
    .await;
    if matches!(outcome, CellOutcome::TimedOut | CellOutcome::Panicked(_)) {
        // `await_cell` joining the scenario's own task proves that task's
        // frame has dropped, on a timeout or a panic alike. It proves
        // nothing about a worker or connection task that frame only asked
        // to abort (`Fleet` and `SignalServer`'s `Drop` cannot `await`,
        // panic unwind included). So wait for those to actually stop too,
        // before the next cell's provisioning sweep can see their
        // still-open connections.
        wait_for_census_to_clear(
            &census,
            std::time::Duration::from_secs(CENSUS_CLEAR_TIMEOUT_SECS),
        )
        .await;
    }
    match outcome {
        CellOutcome::Report(report) => return Some(report),
        CellOutcome::Skipped(reason) => {
            println!(
                "\n> **Skipped** `{}` at {shards} shard(s): {}\n",
                scenario.as_str(),
                reason
            );
        }
        CellOutcome::Panicked(join) => {
            println!(
                "\n> **Failed** `{}` at {shards} shard(s): the scenario panicked \
                 ({join}). Later cells still ran; databases this cell created may \
                 need dropping by hand.\n",
                scenario.as_str(),
            );
        }
        CellOutcome::TimedOut => {
            println!(
                "\n> **Timed out** `{}` at {shards} shard(s): the {CELL_HARD_TIMEOUT_SECS}s \
                 hard cell ceiling was exhausted and the task was aborted. Later cells \
                 still ran; databases this cell created were not dropped and will be \
                 reclaimed by a later run's stale-database sweep.\n",
                scenario.as_str(),
            );
        }
    }
    None
}

async fn run_scenario(
    scenario: BenchScenario,
    shards: u32,
    census: TaskCensus,
) -> Result<ScenarioReport, e2e_bench_support::db::SkipReason> {
    match scenario {
        BenchScenario::Throughput => e2e_bench_support::db::run_throughput(shards, census).await,
        BenchScenario::DispatchLatency => {
            e2e_bench_support::db::run_dispatch_latency(shards, census).await
        }
        BenchScenario::SignalRoundtrip => {
            e2e_bench_support::db::run_signal_roundtrip(shards, census).await
        }
        BenchScenario::ReplayThroughput => {
            Ok(e2e_bench_support::run_replay_throughput(shards).await)
        }
        BenchScenario::Capacity(arm) => {
            capacity_bench_support::db::run_capacity(arm, shards, census).await
        }
    }
}

/// Print the shard-scaling lines of the capacity cells.
///
/// A ratio appears only for a sound cell with one database host and one
/// worker host per shard. A co-located cell never enters a scaling claim.
fn print_shard_scaling(reports: &[ScenarioReport]) {
    let lines = capacity_bench_support::scaling_lines(reports);
    if lines.is_empty() {
        return;
    }
    println!("\n## Shard scaling\n");
    for line in lines {
        println!("* {line}");
    }
    println!();
}

fn print_environment(capacity_ran: bool) {
    println!("## Environment\n");
    println!("| | |");
    println!("|:--|:--|");
    println!(
        "| Logical CPUs | {} |",
        std::thread::available_parallelism()
            .map_or_else(|_| "unknown".to_owned(), |n| n.to_string())
    );
    println!(
        "| OS | {} / {} |",
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    println!("| Profile | `bench` (release) |");
    println!("| Harness | `crates/autumn-harvest/tests/integration/e2e_bench_support.rs` |");
    let (workflow_slots, activity_slots) = e2e_bench_support::worker_slots(
        std::env::var(e2e_bench_support::WORKER_SLOTS_ENV_VAR)
            .ok()
            .as_deref(),
    );
    println!(
        "| Workers | {} per shard in the matrix cells, {workflow_slots} concurrent workflows, \
         {activity_slots} concurrent activities |",
        e2e_bench_support::WORKERS_PER_SHARD,
    );
    println!(
        "| Claim | {} claim loop(s) per worker, {} row(s) per claim statement (`{}`) |",
        e2e_bench_support::claim_loops_override(
            std::env::var(e2e_bench_support::CLAIM_LOOPS_ENV_VAR)
                .ok()
                .as_deref()
        )
        .unwrap_or(autumn_harvest::builder::DEFAULT_MAX_CONCURRENT_CLAIMS),
        e2e_bench_support::rows_per_claim_label(
            std::env::var(e2e_bench_support::CLAIM_BATCH_ENV_VAR)
                .ok()
                .as_deref()
        ),
        e2e_bench_support::CLAIM_BATCH_ENV_VAR,
    );
    let eager = e2e_bench_support::eager_start_enabled(
        std::env::var(e2e_bench_support::EAGER_ENV_VAR)
            .ok()
            .as_deref(),
    );
    println!(
        "| Eager activity start | {} (`{}`) |",
        if eager { "on" } else { "off" },
        e2e_bench_support::EAGER_ENV_VAR,
    );
    println!(
        "| Poll interval | {} ms (LISTEN/NOTIFY wired per shard) |",
        e2e_bench_support::POLL_INTERVAL_MS
    );
    println!(
        "| Pool size | {} per shard, and per worker process in a capacity cell |",
        e2e_bench_support::POOL_SIZE_PER_SHARD
    );
    if capacity_ran {
        println!(
            "| Capacity | {} worker process(es) per shard, {} generator connections per shard, \
             {:.0}s steps x{} |",
            capacity_bench_support::db::worker_processes_per_shard(),
            capacity_bench_support::CAPACITY_GENERATOR_CONNECTIONS_PER_SHARD,
            capacity_bench_support::CAPACITY_STEP_SECS,
            capacity_bench_support::CAPACITY_RATE_MULTIPLIER,
        );
    }
    println!(
        "| Postgres | {} |",
        e2e_bench_support::db::provisioned_postgres_version()
            .unwrap_or_else(|| "unknown (no server was reached)".to_owned())
    );
    println!();
}

/// Report the replay control's spread across the sweep.
///
/// Replay is in-memory and cannot legitimately move with shard count, so any
/// spread across the three cells is the reference box, not the engine. Nothing
/// else in the report compares those cells *against each other*. Each one on
/// its own always looks fine, so without this the control signals nothing.
fn print_replay_control(reports: &[ScenarioReport]) {
    let readings: Vec<f64> = reports
        .iter()
        .filter(|r| r.scenario == BenchScenario::ReplayThroughput)
        .filter_map(|r| r.metric("events_per_sec"))
        .collect();
    let Some(drift) = replay_control_drift_pct(&readings) else {
        return;
    };
    println!("\n## Noise control\n");
    println!(
        "The replay scenario is in-memory and shard-invariant, so its spread across the sweep \
         bounds how much the reference box's own load moved while the other cells were measured."
    );
    println!("\n* replay spread across the sweep: **{drift:.1}%**");
    if drift > REPLAY_CONTROL_DRIFT_PCT {
        println!(
            "* **above the {REPLAY_CONTROL_DRIFT_PCT:.0}% bar**: the box was not quiet during \
             this run. Treat every other number here as carrying at least this much noise, and \
             re-run on an idle machine before publishing."
        );
    } else {
        println!(
            "* within the {REPLAY_CONTROL_DRIFT_PCT:.0}% bar: the box stayed quiet enough for \
             the other cells to be comparable with each other."
        );
    }
    println!();
}

fn print_reproduction_check(reports: &[ScenarioReport]) {
    println!("\n## Reproduction check (±{REPRO_TOLERANCE_PCT:.0}%)\n");
    if PUBLISHED_BASELINES.is_empty() {
        println!("No baselines are published yet, so there is nothing to compare against.\n");
        return;
    }
    println!("| scenario | shards | metric | published | measured | error | verdict |");
    println!("|:--|--:|:--|--:|--:|--:|:--|");
    for report in reports {
        for Metric { key, value } in &report.metrics {
            let Some(published) = baseline_for(report.scenario, report.shards, key) else {
                continue;
            };
            let verdict = value.map_or(ReproVerdict::Outside, |measured| {
                repro_verdict(measured, published, REPRO_TOLERANCE_PCT)
            });
            let error = value
                .and_then(|measured| relative_error_pct(measured, published))
                .map_or_else(|| "n/a".to_owned(), |e| format!("{e:+.1}%"));
            println!(
                "| `{}` | {} | `{key}` | {published:.2} | {} | {error} | {} |",
                report.scenario.as_str(),
                report.shards,
                render_value(*value),
                match verdict {
                    ReproVerdict::Within => "reproduced",
                    ReproVerdict::Outside => "**outside tolerance**",
                }
            );
        }
    }
    println!();
}
