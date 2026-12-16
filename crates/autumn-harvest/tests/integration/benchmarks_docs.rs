//! Docs-drift guard for the end-to-end benchmark suite (issue #941).
//!
//! `docs/benchmarks.md` exists to be *believed*: an evaluating architect sizes a
//! deployment against it and then reproduces it from a fresh clone. That only
//! works while the doc, the harness and the committed topology agree. This
//! suite pins them together, as `alert_pack_docs` and `chaos_docs` do.
//!
//! It also pins the two scope boundaries issue #941 draws, because both are
//! promises to the reader rather than incidental facts:
//!
//! * **No CI gate.** CI-gated end-to-end regression budgets are explicitly out
//!   of scope, so no manifest row may run a benchmark scenario.
//! * **No duplication of issue #786.** The claim/enqueue microbenchmark and the
//!   only performance gate CI runs stay #786's; this suite cross-references them
//!   instead of re-measuring them.
//!
//! Pure: no database, no async. Runs on every OS.

use std::path::{Path, PathBuf};

use super::capacity_bench_support::{
    CAPACITY_DRAIN_GRACE_SECS, CAPACITY_GENERATOR_CONNECTIONS_PER_SHARD,
    CAPACITY_MAX_BACKLOG_GROWTH_FRACTION, CAPACITY_MAX_GENERATOR_WAIT_MS,
    CAPACITY_MAX_LATENCY_GROWTH_MS_PER_SEC, CAPACITY_MAX_P99_GROWTH_RATIO, CAPACITY_MIN_STEP_RUNS,
    CAPACITY_P99_GROWTH_SLACK_MS, CAPACITY_PACING_HOLD_RATIO, CAPACITY_RATE_MULTIPLIER,
    CAPACITY_STEP_SECS, CAPACITY_WINDOWS, CAPACITY_WORKER_PROCESSES_PER_SHARD,
    PUBLISHED_CAPACITY_FILE, WORKER_PROCESSES_ENV_VAR, connection_need_per_shard,
    start_rate_per_shard,
};
use super::e2e_bench_support::CapacityArm;
use super::e2e_bench_support::{
    BenchScenario, CHECK_ENV_VAR, CLAIM_BATCH_ENV_VAR, CLAIM_BATCH_WORKER_DEFAULT,
    CLAIM_LEAN_ENV_VAR, CLAIM_LOOPS_ENV_VAR, COMMIT_PROBE_ENV_VAR, DISPATCHES_PER_WORKFLOW,
    INFLIGHT_ENV_VAR, MAX_CONCURRENT_ACTIVITIES, MAX_CONCURRENT_WORKFLOWS, POOL_SIZE_PER_SHARD,
    PUBLISHED_BASELINES, PUBLISHED_RESULTS_VERSION, REPRO_TOLERANCE_PCT, SCENARIO_FILTER_ENV_VAR,
    SHARD_COUNTS, SHARD_FILTER_ENV_VAR, SHARD_URLS_ENV_VAR, STATS_DIR_ENV_VAR,
    THROUGHPUT_INFLIGHT_PER_SHARD, WORKERS_PER_SHARD, WORKFLOWS_ENV_VAR, rows_per_claim_label,
};

fn repo_root() -> PathBuf {
    // `crates/autumn-harvest/` -> repo root.
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("the crate directory has a parent")
        .to_path_buf()
}

fn read(relative: &str) -> String {
    let path = repo_root().join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{} must exist and be readable: {e}", path.display()))
}

fn benchmarks_doc() -> String {
    read("docs/benchmarks.md")
}

fn results_doc_path() -> String {
    format!("docs/benchmarks/results-v{PUBLISHED_RESULTS_VERSION}.md")
}

#[test]
fn the_published_doc_covers_every_scenario() {
    let doc = benchmarks_doc();
    for scenario in BenchScenario::all() {
        assert!(
            doc.contains(scenario.as_str()),
            "docs/benchmarks.md never mentions the `{}` scenario; issue #941 AC1 publishes \
             all four",
            scenario.as_str()
        );
    }
}

#[test]
fn the_published_doc_covers_every_shard_count() {
    let doc = benchmarks_doc();
    for shards in SHARD_COUNTS {
        assert!(
            doc.contains(&format!("{shards} shard")),
            "docs/benchmarks.md never mentions {shards} shards; issue #941 AC2 publishes every \
             scenario at 1, 2 and 4"
        );
    }
}

#[test]
fn the_documented_command_is_the_committed_runner() {
    let doc = benchmarks_doc();
    assert!(
        doc.contains("cargo xtask bench run"),
        "docs/benchmarks.md must document the one command issue #941 AC3 promises"
    );
    let help = crate::xtask_bin::xtask()
        .args(["bench", "run", "--help"])
        .output()
        .expect("run cargo xtask bench run --help");
    assert!(
        help.status.success(),
        "`cargo xtask bench run` must exist: {}",
        String::from_utf8_lossy(&help.stderr)
    );
    let runner = read("xtask/src/bench/run.rs");
    assert!(
        runner.contains("docker-compose.yml")
            && runner.contains("\"--bench\"")
            && runner.contains("\"e2e_bench\""),
        "xtask/src/bench/run.rs must bring up the committed topology and run the suite"
    );
    assert!(
        runner.contains(&format!("\"{SHARD_URLS_ENV_VAR}\"")),
        "the runner must hand the shard URLs to the harness in {SHARD_URLS_ENV_VAR}"
    );
}

#[test]
fn the_committed_topology_has_a_service_per_shard() {
    let compose = read("benchmarks/docker-compose.yml");
    let widest = SHARD_COUNTS.iter().copied().max().expect("a shard matrix");
    for shard in 0..widest {
        assert!(
            compose.contains(&format!("shard-{shard}:")),
            "benchmarks/docker-compose.yml must define a Postgres service for shard {shard}; \
             the widest sweep runs at {widest} shards"
        );
    }
}

#[test]
fn the_doc_states_the_reproduction_tolerance_the_harness_uses() {
    let doc = benchmarks_doc();
    // The signed form, not a bare `15%`: a doc that said "115%" would satisfy a
    // substring check for "15%" while telling the reader something false.
    let stated = format!("\u{b1}{REPRO_TOLERANCE_PCT:.0}%");
    assert!(
        doc.contains(&stated),
        "docs/benchmarks.md must state the {stated} tolerance the harness compares against"
    );
}

#[test]
fn every_documented_environment_variable_is_one_the_harness_reads() {
    // The knob table is the reader's whole interface to a partial run. Renaming
    // a constant without editing the table silently orphans it.
    let doc = benchmarks_doc();
    for var in [
        SHARD_URLS_ENV_VAR,
        CHECK_ENV_VAR,
        SCENARIO_FILTER_ENV_VAR,
        SHARD_FILTER_ENV_VAR,
        INFLIGHT_ENV_VAR,
        WORKFLOWS_ENV_VAR,
        STATS_DIR_ENV_VAR,
        COMMIT_PROBE_ENV_VAR,
        CLAIM_LOOPS_ENV_VAR,
        CLAIM_BATCH_ENV_VAR,
        CLAIM_LEAN_ENV_VAR,
    ] {
        assert!(
            doc.contains(var),
            "`{var}` is read by the harness but never documented in docs/benchmarks.md"
        );
    }
}

/// The published numbers were taken with one row per claim, and a run with
/// no knob still claims that way. A default worker claims in batches. So the
/// page must state the rows per claim, and how a run takes the worker
/// default.
#[test]
fn the_doc_states_the_rows_per_claim_of_the_published_numbers() {
    let doc = benchmarks_doc();
    let unset = rows_per_claim_label(None);
    assert_eq!(unset, "1", "a run with no knob keeps one row per claim");
    let config_row = format!("| rows per claim statement | {unset} |");
    assert!(
        doc.contains(&config_row),
        "docs/benchmarks.md must carry the configuration row `{config_row}`"
    );
    let knob_row = doc
        .lines()
        .find(|line| line.starts_with(&format!("| `{CLAIM_BATCH_ENV_VAR}` |")))
        .unwrap_or_else(|| panic!("the knob table has no `{CLAIM_BATCH_ENV_VAR}` row"));
    assert!(
        knob_row.contains(&format!("`{CLAIM_BATCH_WORKER_DEFAULT}`")),
        "the `{CLAIM_BATCH_ENV_VAR}` row must name the value that takes the worker default: \
         {knob_row}"
    );
    assert!(
        knob_row.contains("one row per claim"),
        "the `{CLAIM_BATCH_ENV_VAR}` row must say what an unset variable means: {knob_row}"
    );
}

#[test]
fn the_doc_publishes_the_worker_configuration_the_numbers_were_taken_at() {
    // Issue #941 AC2 asks for "a documented worker/concurrency configuration".
    // Documented means on the published page, not only in the run's own output.
    let doc = benchmarks_doc();
    for (label, value) in [
        ("workers per shard", WORKERS_PER_SHARD),
        ("concurrent workflow tasks", MAX_CONCURRENT_WORKFLOWS),
        ("concurrent activity tasks", MAX_CONCURRENT_ACTIVITIES),
        ("connections per shard pool", POOL_SIZE_PER_SHARD),
        (
            "workflows in flight per shard",
            THROUGHPUT_INFLIGHT_PER_SHARD,
        ),
    ] {
        assert!(
            doc.contains(&value.to_string()),
            "docs/benchmarks.md must state the {label} ({value}) the published numbers were \
             taken at"
        );
    }
}

#[test]
fn the_doc_frames_the_numbers_as_reference_machine_guidance() {
    let doc = benchmarks_doc();
    assert!(
        doc.contains("not an SLO"),
        "issue #941 AC5 asks this page to mirror the honesty of docs/alerts/README.md: the \
         numbers are reference-machine guidance, not a service-level objective"
    );
    assert!(
        doc.contains("Reproduce them on your own hardware"),
        "the page must tell a reader to re-measure rather than design against these figures"
    );
}

#[test]
fn the_doc_carries_a_comparison_reading_note_at_the_headline_table() {
    // Issue #1309: a reader compares this page's number against another
    // engine's own page at the headline table. The caveat belongs there,
    // not only in Known limitations further down.
    let doc = benchmarks_doc();
    let heading = "### Reading this next to another engine";
    let note_at = doc
        .find(heading)
        .unwrap_or_else(|| panic!("docs/benchmarks.md must carry a {heading:?} section"));
    let table_end = doc
        .find("### Results by release")
        .expect("docs/benchmarks.md must have a `### Results by release` section");
    assert!(
        note_at < table_end,
        "the comparison-reading note must sit with the headline table, before `### Results by \
         release`, not only further down the page"
    );

    let note = &doc[note_at..table_end];
    assert!(
        note.to_lowercase().contains("unit"),
        "the note must say the unit (whole workflows) differs from what other engines publish"
    );
    assert!(
        note.contains("floor"),
        "the note must say the published configuration is a floor, not a ceiling"
    );
    // Match the bold-rendered multiplier, not a bare digit. A bare `contains`
    // check on "7" also matches the unrelated "23.73" headline figure two
    // lines up. A mistyped multiplier would still pass that check.
    let rendered = format!("**{DISPATCHES_PER_WORKFLOW}**");
    assert!(
        note.contains(&rendered),
        "the note must state the dispatches-per-workflow multiplier as `{rendered}`, pinned to \
         the workflow's real shape, not a number typed by hand"
    );
}

/// The page with every run of whitespace collapsed to one space, so a
/// rewrapped sentence still matches.
fn collapsed_doc() -> String {
    benchmarks_doc()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn the_doc_states_the_capacity_rule_the_harness_applies() {
    let doc = collapsed_doc();
    let percent = |fraction: f64| format!("{:.0}%", fraction * 100.0);
    let noop = start_rate_per_shard(CapacityArm::Noop);
    let canonical = start_rate_per_shard(CapacityArm::Canonical);
    for needle in [
        format!("Each shard has {CAPACITY_WORKER_PROCESSES_PER_SHARD} worker processes"),
        format!("a {CAPACITY_GENERATOR_CONNECTIONS_PER_SHARD}-connection generator pool per shard"),
        format!("A step lasts {CAPACITY_STEP_SECS:.0} s"),
        format!(
            "The first step offers {noop:.0} starts/s per shard for `capacity_noop` and \
             {canonical:.0} for `capacity_canonical`"
        ),
        format!("{CAPACITY_RATE_MULTIPLIER} times more"),
        format!("a step drains for up to {CAPACITY_DRAIN_GRACE_SECS} s"),
        format!(
            "in {} equal windows",
            ["zero", "one", "two", "three", "four"][CAPACITY_WINDOWS]
        ),
        format!(
            "at least {} of the offered rate",
            percent(CAPACITY_PACING_HOLD_RATIO)
        ),
        format!("the p99 generator wait is at most {CAPACITY_MAX_GENERATOR_WAIT_MS:.0} ms"),
        format!("at least {CAPACITY_MIN_STEP_RUNS} runs"),
        format!(
            "at most {} of the offered rate,",
            percent(CAPACITY_MAX_BACKLOG_GROWTH_FRACTION)
        ),
        format!("grows at most {CAPACITY_MAX_LATENCY_GROWTH_MS_PER_SEC:.0} ms per second"),
        format!(
            "at most {CAPACITY_MAX_P99_GROWTH_RATIO:.0} times the p99 of the second window, plus \
             {CAPACITY_P99_GROWTH_SLACK_MS:.0} ms"
        ),
        format!(
            "= {} connections",
            connection_need_per_shard(CAPACITY_WORKER_PROCESSES_PER_SHARD)
        ),
    ] {
        assert!(
            doc.contains(&needle),
            "docs/benchmarks.md must state `{needle}`, the value the harness uses"
        );
    }
}

#[test]
fn the_doc_states_that_the_closed_loop_cell_is_latency_bound() {
    let doc = collapsed_doc();
    assert!(
        doc.contains("**The closed-loop `throughput` cell is latency-bound.**"),
        "docs/benchmarks.md must say that the closed-loop cell is not a capacity figure"
    );
}

#[test]
fn the_doc_states_that_a_co_located_shard_cell_is_not_a_scaling_result() {
    let doc = collapsed_doc();
    assert!(
        doc.contains("**A co-located shard cell is not a scaling result.**"),
        "docs/benchmarks.md must say that shards on one host give no scaling result"
    );
}

#[test]
fn the_doc_covers_each_capacity_arm_its_knob_and_its_results() {
    let doc = benchmarks_doc();
    for arm in BenchScenario::capacity() {
        assert!(
            doc.contains(&format!("`{}`", arm.as_str())),
            "docs/benchmarks.md never names the `{}` arm",
            arm.as_str()
        );
    }
    assert!(
        doc.contains(WORKER_PROCESSES_ENV_VAR),
        "docs/benchmarks.md must document `{WORKER_PROCESSES_ENV_VAR}`"
    );
    let link = PUBLISHED_CAPACITY_FILE
        .strip_prefix("docs/")
        .expect("the capacity results live under docs/");
    assert!(
        doc.contains(&format!("]({link})")),
        "docs/benchmarks.md must link the capacity results file {link}"
    );
}

#[test]
fn the_doc_names_no_competitor_engine() {
    // Issue #1309 AC: "No competitor figures are quoted on the page." Naming
    // one invites pairing it with a number. This suite has not run that
    // engine's own benchmark, so it cannot vouch for the figure or its
    // staleness.
    let doc = benchmarks_doc().to_lowercase();
    for name in [
        "temporal",
        "dbos",
        "cadence",
        "zeebe",
        "conductor",
        "restate",
    ] {
        assert!(
            !doc.contains(name),
            "docs/benchmarks.md names a competitor engine ({name}); issue #1309 asks this page \
             to explain the comparison methodology, never quote a competitor's own figure"
        );
    }
}

#[test]
fn the_doc_cross_references_the_claim_path_microbenchmark() {
    let doc = benchmarks_doc();
    assert!(
        doc.contains("#786"),
        "issue #941 AC5 requires an explicit cross-reference to #786's claim-path \
         microbenchmark as the component-level complement"
    );
    assert!(
        doc.contains("docs/performance.md") || doc.contains("performance.md"),
        "the cross-reference must point at the page #786 publishes"
    );
}

#[test]
fn this_suite_does_not_duplicate_the_claim_path_scenarios() {
    for scenario in BenchScenario::all() {
        let id = scenario.as_str();
        assert!(
            !id.contains("claim") && !id.contains("enqueue"),
            "`{id}` re-measures issue #786's territory; #941 AC5 says no duplication of its \
             claim/enqueue scenarios"
        );
    }
}

#[test]
fn no_ci_manifest_row_runs_the_end_to_end_benchmark() {
    // Issue #941: "CI-gated regression budgets for these end-to-end numbers"
    // is out of scope. A row that ran a scenario would also be a 20-minute,
    // Docker-topology CI job on every PR.
    let manifest = read(".github/ci/integration-suites.txt");
    for line in manifest.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        assert!(
            !line.contains("e2e_bench"),
            "a CI manifest row runs an end-to-end benchmark scenario, which issue #941 puts \
             out of scope:\n  {line}"
        );
    }
}

#[test]
fn the_docs_drift_guard_itself_runs_in_ci() {
    // The guard is only worth having if CI executes it.
    let manifest = read(".github/ci/integration-suites.txt");
    assert!(
        manifest
            .lines()
            .filter(|l| !l.trim_start().starts_with('#'))
            .any(|l| l.contains("benchmarks_docs")),
        "add a manifest row for `benchmarks_docs` — a docs guard that never runs is not a guard"
    );
}

#[test]
fn every_published_baseline_appears_on_its_own_row_in_the_versioned_results_file() {
    let results = read(&results_doc_path());
    for baseline in PUBLISHED_BASELINES {
        // The harness renders the results table, so match the whole row. A
        // bare-number check passes when the right value sits on the wrong
        // scenario or shard count, which is exactly the drift worth catching.
        let row = format!(
            "| `{}` | {} | `{}` | {:.2} |",
            baseline.scenario.as_str(),
            baseline.shards,
            baseline.metric,
            baseline.value,
        );
        assert!(
            results.contains(&row),
            "the published baseline for `{}` at {} shards ({} = {:.2}) has no matching row in \
             {} — the harness's constants and the results file must be the same numbers, on \
             the same rows.\nExpected row: {row}",
            baseline.scenario.as_str(),
            baseline.shards,
            baseline.metric,
            baseline.value,
            results_doc_path(),
        );
    }
}

#[test]
fn every_headline_number_is_also_on_the_index_page() {
    // The changelog and the planning record both claim the doc must contain the
    // published baselines. It does -- docs/benchmarks.md carries a headline
    // table -- and this is what keeps that claim true.
    let doc = benchmarks_doc();
    for baseline in PUBLISHED_BASELINES {
        let rendered = format!("{:.2}", baseline.value);
        // Large counts are rendered with thin spaces for readability on the
        // index page, so compare on the digits alone.
        let digits: String = rendered.chars().filter(char::is_ascii_digit).collect();
        let doc_digits: String = doc.chars().filter(char::is_ascii_digit).collect();
        assert!(
            doc_digits.contains(&digits),
            "the published baseline {rendered} for `{}` at {} shards does not appear in \
             docs/benchmarks.md",
            baseline.scenario.as_str(),
            baseline.shards,
        );
    }
}

#[test]
fn the_results_file_for_this_version_is_linked_from_the_index() {
    let doc = benchmarks_doc();
    assert!(
        doc.contains(&format!("results-v{PUBLISHED_RESULTS_VERSION}.md")),
        "docs/benchmarks.md must link the published release's results file (issue #941 AC4 \
         keeps each release's numbers rather than overwriting them)"
    );
}

#[test]
fn the_results_file_records_the_hardware_it_was_measured_on() {
    let results = read(&results_doc_path());
    for required in ["Postgres", "CPU", "topology"] {
        assert!(
            results.contains(required),
            "the versioned results file must record `{required}`; issue #941 AC4 asks for exact \
             hardware, OS, Postgres version, methodology and configuration"
        );
    }
}

#[test]
fn the_headline_table_names_the_published_version() {
    // Issue #1972: the headline must say which release it measured.
    let heading = format!("### Headline numbers, v{PUBLISHED_RESULTS_VERSION}");
    assert!(
        benchmarks_doc().contains(&heading),
        "docs/benchmarks.md must head its table with {heading:?}"
    );
}

#[test]
fn every_earlier_release_stays_published() {
    // Issue #941 AC4 keeps each release's numbers. A new release adds a file.
    // It does not replace one, so every results file on disk stays linked.
    let doc = benchmarks_doc();
    let dir = repo_root().join("docs/benchmarks");
    let files: Vec<String> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{} must be readable: {e}", dir.display()))
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("md"))
        })
        .filter_map(|path| path.file_name()?.to_str().map(str::to_string))
        .filter(|name| name.starts_with("results-v"))
        .collect();
    assert!(
        files.contains(&format!("results-v{PUBLISHED_RESULTS_VERSION}.md")),
        "docs/benchmarks/ must hold the results file for {PUBLISHED_RESULTS_VERSION}"
    );
    assert!(files.len() >= 2, "the 0.6.0 results file must stay on disk");
    for file in files {
        assert!(
            doc.contains(&file),
            "docs/benchmarks.md must keep linking {file}"
        );
    }
}

#[test]
fn every_headline_number_sits_in_its_own_cell_on_the_index_page() {
    // The digit check above passes when two cells swap. This one reads the
    // headline row and the shard column of each published baseline.
    let doc = benchmarks_doc();
    for baseline in PUBLISHED_BASELINES {
        let label = match baseline.metric {
            "workflows_per_sec" => "workflows/sec",
            "p50_ms" => "p50 ms",
            "p99_ms" => "p99 ms",
            "events_per_sec" => "events/sec",
            other => panic!("no headline label for metric `{other}`"),
        };
        let prefix = format!("| `{}` | {label} |", baseline.scenario.as_str());
        let row = doc
            .lines()
            .find(|line| line.starts_with(&prefix))
            .unwrap_or_else(|| panic!("docs/benchmarks.md has no headline row {prefix:?}"));
        let column = SHARD_COUNTS
            .iter()
            .position(|shards| *shards == baseline.shards)
            .expect("every baseline uses a published shard count");
        let cell: String = row
            .trim_matches('|')
            .split('|')
            .nth(2 + column)
            .unwrap_or_default()
            .chars()
            .filter(|c| c.is_ascii_digit() || *c == '.')
            .collect();
        assert_eq!(
            cell,
            format!("{:.2}", baseline.value),
            "headline row {prefix:?} at {} shards must read the published baseline",
            baseline.shards
        );
    }
}
