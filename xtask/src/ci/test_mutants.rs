//! `cargo xtask ci test-mutants`: does a changed database test catch a fault
//! that its old version misses?
//!
//! `test-mutants.yml` runs it on a pull request. The mutant gate of the
//! coding agents runs on a machine with 8 GB. One compiler takes 8.7 GB for
//! the `integration` test with the `db` feature. A hosted runner has 16 GB
//! and Docker.
//!
//! The run has three steps:
//!
//! - `plan` picks the changed test modules that have a `linux` row in the
//!   suite manifest. It lists the mutants of the changed functions, and
//!   writes the job matrix.
//! - `arm` runs one shard of the mutants in one arm. The arm `new` has the
//!   tests of the head, and `old` has the tests of the fork point. Both have
//!   the source of the head.
//! - `verdict` pairs the outcomes by name and writes the job summary.
//!
//! Both steps work in a worktree of their own, with one rewrite. The tool reads
//! a type by its name. It knows `Result`, but not the alias `HarvestResult`,
//! which most functions of the crate return. It then writes bodies that never
//! compile. So the worktree spells the alias as `Result`.
//!
//! An arm runs only the changed modules, because the whole database suite
//! takes hours for one mutant. So a gain says that the changed files now
//! catch a fault. Another test file could catch the same fault already.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use smop::prelude::*;

use super::run_suites::{read_manifest, records};
use super::runner::append_github_output;
use crate::util::repo_root;

/// The crate that the run mutates.
const CRATE: &str = "autumn-harvest";
/// The sources that a mutant can change.
const SOURCES: &str = "crates/autumn-harvest/src";
/// The folder of the test modules.
const TESTS: &str = "crates/autumn-harvest/tests/integration";
/// The alias that the tool does not know.
const ALIAS: &str = "HarvestResult<";
/// The same type under a name that the tool knows.
const KNOWN: &str = "crate::error::known::Result<";
/// The file that gets `KNOWN`, and its text.
const KNOWN_FILE: &str = "crates/autumn-harvest/src/error.rs";
const KNOWN_TEXT: &str = "\npub mod known { pub type Result<T> = super::HarvestResult<T>; }\n";
/// The mutants that one shard aims for. A rebuild takes 5 to 6 minutes, so a
/// shard ends in about 2 hours.
const PER_SHARD: usize = 20;
/// The most shards of one arm. The runs share the job slots of CI.
const MAX_SHARDS: usize = 4;
/// The most survivors that the summary lists.
const MAX_SURVIVORS: usize = 20;
/// The exit code of `timeout` when the time ran out.
const TIMED_OUT: i32 = 124;

/// Each step of `cargo xtask ci test-mutants`.
#[derive(Debug, Subcommand)]
pub enum Step {
    /// Write the outputs `run` and `matrix` for the pull request.
    Plan(Range),
    /// Run one shard of one arm.
    Arm(ArmArgs),
    /// Judge the outcomes that the arms left in a folder.
    Verdict {
        /// The folder with one `mutants-<arm>-<shard>` folder for each job.
        dir: PathBuf,
        /// The matrix that `plan` wrote.
        #[arg(long)]
        matrix: String,
    },
}

/// The commits of a pull request.
#[derive(Debug, Args)]
pub struct Range {
    /// The base commit of the pull request.
    #[arg(long)]
    base: String,
}

/// Arguments of `cargo xtask ci test-mutants arm`.
#[derive(Debug, Args)]
pub struct ArmArgs {
    #[command(flatten)]
    range: Range,
    /// The tests to run: `new` or `old`.
    #[arg(long)]
    arm: Arm,
    /// The shard, as `0/4`.
    #[arg(long)]
    shard: String,
    /// The minutes before the run stops and keeps its outcomes.
    #[arg(long)]
    minutes: u32,
    /// The folder of the outcomes.
    #[arg(long)]
    out: PathBuf,
}

/// Which version of the tests runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Arm {
    /// The tests of the head.
    New,
    /// The tests of the fork point.
    Old,
}

/// One job of the matrix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    /// The arm.
    pub arm: Arm,
    /// The index of the shard.
    pub shard: usize,
    /// The shards of the arm.
    pub shards: usize,
}

/// The test modules that a run measures.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Suites {
    /// The changed modules.
    pub modules: BTreeSet<String>,
    /// The test filters of their manifest rows.
    pub filters: BTreeSet<String>,
    /// The features of their rows.
    pub features: BTreeSet<String>,
}

/// The test module of `path`: `a` for `a.rs` and for `a/b.rs`.
fn module_of(path: &str) -> Option<&str> {
    let rest = path.strip_prefix(TESTS)?.strip_prefix('/')?;
    let module = match rest.split_once('/') {
        Some((folder, _)) => folder,
        None => rest.strip_suffix(".rs")?,
    };
    (module != "mod").then_some(module)
}

/// The suites of `changed` that CI runs against a live database.
pub fn suites(changed: &[&str], manifest: &str) -> Suites {
    let modules: BTreeSet<&str> = changed.iter().filter_map(|path| module_of(path)).collect();
    let mut found = Suites::default();
    for row in records(manifest) {
        let fields: Vec<&str> = row.split_whitespace().collect();
        let ["linux", CRATE, "integration", features, filter] = fields[..] else {
            continue;
        };
        // libtest matches a filter anywhere in the path of a test. So a bare
        // filter also runs each module whose name holds it.
        let hits: Vec<&str> = match filter.split_once("::") {
            Some((module, _)) => modules.get(module).copied().into_iter().collect(),
            None => modules
                .iter()
                .copied()
                .filter(|module| module.contains(filter))
                .collect(),
        };
        if hits.is_empty() {
            continue;
        }
        for module in hits {
            found.modules.insert(module.to_owned());
            // Only the changed module runs, and not a longer name.
            found.filters.insert(if filter.contains("::") {
                filter.to_owned()
            } else {
                format!("{module}::")
            });
        }
        if features != "-" {
            found
                .features
                .extend(features.split(',').map(str::to_owned));
        }
    }
    found
}

/// The jobs for `mutants` mutants. With `has_old` false, no changed module
/// was there before, so its old version catches nothing and needs no job.
pub fn matrix(mutants: usize, has_old: bool) -> Vec<Job> {
    let shards = mutants.div_ceil(PER_SHARD).min(MAX_SHARDS);
    let arms: &[Arm] = if has_old {
        &[Arm::New, Arm::Old]
    } else {
        &[Arm::New]
    };
    arms.iter()
        .flat_map(|&arm| (0..shards).map(move |shard| Job { arm, shard, shards }))
        .collect()
}

/// The outcomes of one arm.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// Whether each shard that wrote outcomes passed with no mutant.
    pub baseline_ok: bool,
    /// Whether the arm caught each mutant. A mutant that did not build or
    /// that ran out of time is not here.
    pub caught: BTreeMap<String, bool>,
}

impl Report {
    /// Reads the `outcomes.json` of each shard.
    fn read(texts: &[String]) -> Result<Self> {
        let mut report = Self {
            baseline_ok: !texts.is_empty(),
            ..Self::default()
        };
        for text in texts {
            let doc: serde_json::Value =
                serde_json::from_str(text).context("reading outcomes.json")?;
            let outcomes = doc["outcomes"]
                .as_array()
                .context("outcomes.json has no outcomes")?;
            let mut baseline = false;
            for outcome in outcomes {
                let summary = outcome["summary"].as_str().unwrap_or_default();
                if outcome["scenario"].as_str() == Some("Baseline") {
                    baseline = summary == "Success";
                    continue;
                }
                let name = outcome["scenario"]["Mutant"]["name"].as_str();
                let caught = match summary {
                    "CaughtMutant" => true,
                    "MissedMutant" => false,
                    _ => continue,
                };
                if let Some(name) = name {
                    report.caught.insert(name.to_owned(), caught);
                }
            }
            report.baseline_ok &= baseline;
        }
        Ok(report)
    }
}

/// What the run found. The rules are the ones of the mutant gate of the
/// coding agents, so both give the same word for the same outcomes.
#[derive(Debug, PartialEq, Eq)]
pub struct Judgement {
    /// `gain`, `no gain` or `unmeasured`.
    pub verdict: &'static str,
    /// The mutants that both arms measured.
    pub counted: usize,
    /// Caught by the new tests only.
    pub gained: usize,
    /// Caught by the old tests only.
    pub lost: usize,
    /// The mutants that the new tests miss.
    pub survivors: Vec<String>,
}

/// Judges the arms. `old` is `None` when no changed module was there before.
/// `whole` says that each job ended its shard. A cut run never says
/// `no gain` for the lack of a gain: a mutant that did not run could show it.
pub fn judge(new: &Report, old: Option<&Report>, whole: bool) -> Judgement {
    let mut judged = Judgement {
        verdict: "unmeasured",
        counted: 0,
        gained: 0,
        lost: 0,
        survivors: Vec::new(),
    };
    if !new.baseline_ok || old.is_some_and(|old| !old.baseline_ok) {
        return judged;
    }
    for (name, &now) in &new.caught {
        let before = match old {
            None => false,
            Some(old) => match old.caught.get(name) {
                Some(&caught) => caught,
                None => continue,
            },
        };
        judged.counted += 1;
        judged.gained += usize::from(now && !before);
        judged.lost += usize::from(before && !now);
        if !now {
            judged.survivors.push(name.clone());
        }
    }
    judged.verdict = match (judged.counted, judged.gained, judged.lost) {
        (0, _, _) => "unmeasured",
        (_, _, 1..) => "no gain",
        (_, 1.., 0) => "gain",
        (_, 0, 0) if whole => "no gain",
        (_, 0, 0) => "unmeasured",
    };
    judged
}

/// The text of the job summary.
fn summary(judged: &Judgement, whole: bool) -> String {
    let mut text = format!(
        "## Test mutants: {}\n\nThe changed database tests ran on {} mutants of the changed \
         functions: {} kills gained, {} lost, {} missed.\n",
        judged.verdict,
        judged.counted,
        judged.gained,
        judged.lost,
        judged.survivors.len()
    );
    if !whole {
        text.push_str("\nSome mutants did not run in time, or a job failed.\n");
    }
    if judged.verdict != "unmeasured" {
        text.push_str(
            "\nOnly the changed test files ran. Another test file can catch the same faults.\n",
        );
    }
    if !judged.survivors.is_empty() {
        text.push_str("\nMissed:\n\n");
        for name in judged.survivors.iter().take(MAX_SURVIVORS) {
            let _ = writeln!(text, "- `{}`", name.replace(KNOWN, ALIAS).replace('`', "'"));
        }
    }
    text
}

fn git(args: &[&str]) -> Result<String> {
    sh::cmd("git").args(args).dir(repo_root()).quiet().output()
}

/// The fork point, the changed test files and the suites of a pull request.
struct Change {
    fork: String,
    tests: Vec<String>,
    suites: Suites,
}

impl Change {
    fn read(range: &Range) -> Result<Self> {
        let fork = git(&["merge-base", &range.base, "HEAD"])?.trim().to_owned();
        let changed = git(&[
            "diff",
            "--name-only",
            "--no-renames",
            &fork,
            "HEAD",
            "--",
            TESTS,
        ])?;
        let tests: Vec<String> = changed.lines().map(str::to_owned).collect();
        let paths: Vec<&str> = tests.iter().map(String::as_str).collect();
        let suites = suites(&paths, &read_manifest()?);
        Ok(Self {
            fork,
            tests,
            suites,
        })
    }

    /// Whether the fork point has the file `path`.
    fn had(&self, path: &str) -> bool {
        git(&["cat-file", "-e", &format!("{}:{path}", self.fork)]).is_ok()
    }

    /// Whether a changed module was there before.
    fn has_old(&self) -> bool {
        self.suites.modules.iter().any(|module| {
            self.had(&format!("{TESTS}/{module}.rs"))
                || self.had(&format!("{TESTS}/{module}/mod.rs"))
        })
    }

    /// The diff of the source, with the type names of the worktree. The tool
    /// takes the mutants of each function that the diff touches.
    fn source_diff(&self) -> Result<String> {
        let diff = git(&[
            "diff",
            "--no-color",
            "--no-ext-diff",
            &self.fork,
            "HEAD",
            "--",
            SOURCES,
        ])?;
        Ok(spell_out(&diff))
    }
}

/// Replaces the alias in each return type of `text`. No line moves.
fn spell_out(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("-> ") {
        let (head, tail) = rest.split_at(at + 3);
        out.push_str(head);
        rest = tail;
        for path in ["", "crate::", "crate::error::"] {
            if let Some(after) = tail
                .strip_prefix(path)
                .and_then(|tail| tail.strip_prefix(ALIAS))
            {
                out.push_str(KNOWN);
                rest = after;
                break;
            }
        }
    }
    out.push_str(rest);
    out
}

/// A worktree of `HEAD` that the run can change. Dropping it removes it.
struct Tree {
    dir: smop::fs::TempDir,
}

impl Tree {
    fn new() -> Result<Self> {
        let tree = Self {
            dir: smop::fs::temp_dir()?,
        };
        let path = tree.path();
        git(&["worktree", "add", "-q", "--detach", &path.to_string_lossy()])?;
        let sources = sh::cmd("git")
            .args(["ls-files", "--"])
            .arg(format!("{SOURCES}/*.rs"))
            .dir(&path)
            .output_lines()?;
        for name in &sources {
            let file = path.join(name);
            let old = std::fs::read_to_string(&file)
                .with_context(|| format!("reading {}", file.display()))?;
            let mut new = spell_out(&old);
            if name == KNOWN_FILE {
                new.push_str(KNOWN_TEXT);
            }
            if new != old {
                std::fs::write(&file, new)
                    .with_context(|| format!("writing {}", file.display()))?;
            }
        }
        Ok(tree)
    }

    fn path(&self) -> PathBuf {
        self.dir.path().join("tree")
    }

    /// Puts each changed test file back to the fork point.
    fn restore_tests(&self, change: &Change) -> Result<()> {
        for path in &change.tests {
            let file = self.path().join(path);
            if change.had(path) {
                sh::cmd("git")
                    .args(["checkout", &change.fork, "--", path])
                    .dir(self.path())
                    .run()?;
            } else if file.exists() {
                std::fs::remove_file(&file)
                    .with_context(|| format!("removing {}", file.display()))?;
            }
        }
        Ok(())
    }
}

impl Drop for Tree {
    fn drop(&mut self) {
        // A failure leaves an entry that `git worktree prune` removes.
        let path = self.path();
        let _ = git(&["worktree", "remove", "--force", &path.to_string_lossy()]);
    }
}

fn plan(range: &Range) -> Result<ExitCode> {
    let change = Change::read(range)?;
    let mut jobs = Vec::new();
    if change.suites.modules.is_empty() {
        println!("No changed test module has a live database row. Nothing to measure.");
    } else {
        let source = change.source_diff()?;
        let listed = if source.is_empty() {
            String::new()
        } else {
            let tree = Tree::new()?;
            let diff = tree.dir.path().join("source.diff");
            std::fs::write(&diff, source).context("writing the diff")?;
            sh::cmd("cargo")
                .args(["mutants", "--list", "--package", CRATE, "--in-diff"])
                .arg(&diff)
                .dir(tree.path())
                .output()?
        };
        let mutants = listed.lines().filter(|line| !line.is_empty()).count();
        println!(
            "{mutants} mutants for the modules {:?}",
            change.suites.modules
        );
        jobs = matrix(mutants, change.has_old());
    }
    let matrix = serde_json::to_string(&jobs)?;
    println!("{matrix}");
    if env::is_ci() {
        append_github_output("run", if jobs.is_empty() { "false" } else { "true" })?;
        append_github_output("matrix", &matrix)?;
    }
    Ok(ExitCode::SUCCESS)
}

/// The words after `cargo` for one shard.
fn mutants_args(suites: &Suites, shard: &str, diff: &str, out: &str) -> Vec<String> {
    let mut words: Vec<String> = [
        "mutants",
        "--in-place",
        "--no-shuffle",
        "--package",
        CRATE,
        "--in-diff",
        diff,
        "--shard",
        shard,
        "--output",
        out,
        // The words after `--` reach the test run only. This one also keeps
        // the build to the one test target.
        "--cargo-arg=--test=integration",
    ]
    .map(str::to_owned)
    .into();
    if !suites.features.is_empty() {
        words.push("--features".to_owned());
        let features: Vec<&str> = suites.features.iter().map(String::as_str).collect();
        words.push(features.join(","));
    }
    words.extend(["--", "--"].map(str::to_owned));
    words.extend(suites.filters.iter().cloned());
    // The live database suites run one at a time, as `run-suites` does.
    words.push("--test-threads=1".to_owned());
    words
}

fn arm(args: &ArmArgs) -> Result<ExitCode> {
    let change = Change::read(&args.range)?;
    std::fs::create_dir_all(&args.out)
        .with_context(|| format!("creating {}", args.out.display()))?;
    let out = std::path::absolute(&args.out)?;
    let diff = out.join("source.diff");
    std::fs::write(&diff, change.source_diff()?).context("writing the diff")?;
    let tree = Tree::new()?;
    if args.arm == Arm::Old {
        tree.restore_tests(&change)?;
    }
    // `timeout` sends SIGINT first. The tool then ends its build and keeps the
    // outcomes so far.
    let status = sh::cmd("timeout")
        .args(["--signal=INT", "--kill-after=120"])
        .arg(format!("{}m", args.minutes))
        .arg("cargo")
        .args(mutants_args(
            &change.suites,
            &args.shard,
            &diff.to_string_lossy(),
            &out.to_string_lossy(),
        ))
        .dir(tree.path())
        .status()?;
    let code = status.code().unwrap_or(-1);
    println!("cargo mutants ended with {code}");
    // 0: all caught. 2: some missed. 3: some timed out. 4: the tests fail with
    // no mutant, which `verdict` reads from the outcomes.
    Ok(crate::util::gate_exit(matches!(
        code,
        0 | 2..=4 | TIMED_OUT
    )))
}

/// The outcomes of the jobs of `arm`, and whether each one ended its shard.
fn read_arm(dir: &Path, jobs: &[Job], arm: Arm) -> Result<(Report, bool)> {
    let mut texts = Vec::new();
    let mut whole = true;
    for job in jobs.iter().filter(|job| job.arm == arm) {
        let name = match arm {
            Arm::New => "new",
            Arm::Old => "old",
        };
        let path = dir
            .join(format!("mutants-{name}-{}", job.shard))
            .join("mutants.out/outcomes.json");
        match std::fs::read_to_string(&path) {
            Ok(text) => {
                whole &= ended(&text)?;
                texts.push(text);
            }
            Err(error) => {
                println!("{}: {error}", path.display());
                whole = false;
            }
        }
    }
    Ok((Report::read(&texts)?, whole))
}

/// Whether the shard of `outcomes.json` ran each of its mutants.
fn ended(text: &str) -> Result<bool> {
    let doc: serde_json::Value = serde_json::from_str(text).context("reading outcomes.json")?;
    Ok(doc["end_time"].is_string())
}

fn verdict(dir: &Path, matrix: &str) -> Result<ExitCode> {
    let jobs: Vec<Job> = serde_json::from_str(matrix).context("reading the matrix")?;
    let (new, mut whole) = read_arm(dir, &jobs, Arm::New)?;
    let old = if jobs.iter().any(|job| job.arm == Arm::Old) {
        let (old, old_whole) = read_arm(dir, &jobs, Arm::Old)?;
        whole &= old_whole;
        Some(old)
    } else {
        None
    };
    let judged = judge(&new, old.as_ref(), whole);
    let text = summary(&judged, whole);
    println!("{text}");
    if let Ok(path) = std::env::var("GITHUB_STEP_SUMMARY") {
        std::fs::write(&path, &text).with_context(|| format!("writing {path}"))?;
    }
    println!("::notice title=Test mutants::{}", judged.verdict);
    // The run only reports. A weak test is no reason to hold back a change.
    Ok(ExitCode::SUCCESS)
}

/// Runs one step of `cargo xtask ci test-mutants`.
pub fn run(step: Step) -> Result<ExitCode> {
    match step {
        Step::Plan(range) => plan(&range),
        Step::Arm(args) => arm(&args),
        Step::Verdict { dir, matrix } => verdict(&dir, &matrix),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MANIFEST: &str = "\
# osclass crate target features filter
allos autumn-harvest integration testing -
linux autumn-harvest integration - claim_tests
linux autumn-harvest integration - claim_tests_more
linux autumn-harvest integration testing,chaos chaos_tests::kills
linux autumn-harvest-plugin claim_tests - -
linuxpart autumn-harvest integration - split_tests
";

    fn names(items: &[&str]) -> BTreeSet<String> {
        items.iter().map(|item| (*item).to_owned()).collect()
    }

    #[test]
    fn a_changed_module_with_a_database_row_is_measured() {
        let changed = [
            "crates/autumn-harvest/tests/integration/claim_tests.rs",
            "crates/autumn-harvest/tests/integration/chaos_tests/kill.rs",
            "crates/autumn-harvest/tests/integration/mod.rs",
            "crates/autumn-harvest/tests/integration/plain_docs.rs",
            "crates/autumn-harvest/tests/property/split_tests.rs",
        ];
        let found = suites(&changed, MANIFEST);
        assert_eq!(found.modules, names(&["chaos_tests", "claim_tests"]));
        assert_eq!(
            found.filters,
            names(&["chaos_tests::kills", "claim_tests::"])
        );
        assert_eq!(found.features, names(&["chaos", "testing"]));
        assert_eq!(suites(&changed[2..], MANIFEST), Suites::default());
    }

    #[test]
    fn the_committed_manifest_has_rows_that_the_run_reads() {
        let text = crate::util::read_repo_file(super::super::run_suites::MANIFEST).unwrap();
        let changed = ["crates/autumn-harvest/tests/integration/activity_enqueue_batch_perf.rs"];
        let found = suites(&changed, &text);
        assert_eq!(found.filters, names(&["activity_enqueue_batch_perf::"]));
    }

    /// A filter of a row can be a part of the module name.
    #[test]
    fn a_row_with_a_short_filter_covers_its_module() {
        let text = crate::util::read_repo_file(super::super::run_suites::MANIFEST).unwrap();
        for module in [
            "admission_gate_authoritative_tests",
            "force_fail_tests",
            "rate_limit_key_tests",
            "dag_compensation_tests",
            "nd_block_tests",
        ] {
            let path = format!("crates/autumn-harvest/tests/integration/{module}.rs");
            let found = suites(&[&path], &text);
            assert!(found.modules.contains(module), "{module}");
            assert!(
                found
                    .filters
                    .iter()
                    .all(|f| f.starts_with(&format!("{module}::"))),
                "{module}"
            );
        }
    }

    #[test]
    fn the_matrix_follows_the_count_up_to_its_bound() {
        assert_eq!(matrix(0, true), Vec::new());
        assert_eq!(matrix(1, false).len(), 1);
        assert_eq!(matrix(PER_SHARD, true).len(), 2);
        assert_eq!(matrix(PER_SHARD + 1, true).len(), 4);
        assert_eq!(matrix(9_999, true).len(), 2 * MAX_SHARDS);
        let text = serde_json::to_string(&matrix(1, true)).unwrap();
        assert_eq!(
            text,
            r#"[{"arm":"new","shard":0,"shards":1},{"arm":"old","shard":0,"shards":1}]"#
        );
    }

    #[test]
    fn the_tool_runs_only_the_changed_modules() {
        let changed = ["crates/autumn-harvest/tests/integration/chaos_tests/kill.rs"];
        let words = mutants_args(&suites(&changed, MANIFEST), "1/2", "d", "o").join(" ");
        assert_eq!(
            words,
            "mutants --in-place --no-shuffle --package autumn-harvest --in-diff d --shard 1/2 \
             --output o --cargo-arg=--test=integration --features chaos,testing -- -- \
             chaos_tests::kills \
             --test-threads=1"
        );
    }

    #[test]
    fn a_return_type_gets_the_name_that_the_tool_knows() {
        let text = "fn a() -> HarvestResult<u8> {}\nfn b(x: HarvestResult<u8>) -> crate::error::HarvestResult<()>;\n\
                    fn c() -> crate::HarvestResult<u8> {}\nfn d() -> u8 {}\n";
        assert_eq!(
            spell_out(text),
            format!(
                "fn a() -> {KNOWN}u8> {{}}\nfn b(x: HarvestResult<u8>) -> {KNOWN}()>;\n\
                 fn c() -> {KNOWN}u8> {{}}\nfn d() -> u8 {{}}\n"
            )
        );
    }

    fn outcomes(baseline: &str, rows: &[(&str, &str)]) -> String {
        let mut all = vec![serde_json::json!({"scenario": "Baseline", "summary": baseline})];
        all.extend(rows.iter().map(|(name, summary)| {
            serde_json::json!({"scenario": {"Mutant": {"name": name}}, "summary": summary})
        }));
        serde_json::json!({"outcomes": all, "end_time": "2027-01-01T00:00:00Z"}).to_string()
    }

    fn report(rows: &[(&str, &str)]) -> Report {
        Report::read(&[outcomes("Success", rows)]).unwrap()
    }

    const CAUGHT: &str = "CaughtMutant";
    const MISSED: &str = "MissedMutant";

    #[test]
    fn a_gain_needs_a_new_kill_and_no_lost_one() {
        let new = report(&[("a", CAUGHT), ("b", MISSED), ("c", "Unviable")]);
        let old = report(&[("a", MISSED), ("b", MISSED), ("c", CAUGHT)]);
        let judged = judge(&new, Some(&old), true);
        assert_eq!((judged.verdict, judged.counted), ("gain", 2));
        assert_eq!(judged.survivors, ["b"]);
        let old = report(&[("a", MISSED), ("b", CAUGHT)]);
        let judged = judge(&new, Some(&old), true);
        assert_eq!((judged.verdict, judged.lost), ("no gain", 1));
    }

    #[test]
    fn a_new_module_gains_each_kill() {
        let judged = judge(&report(&[("a", CAUGHT)]), None, true);
        assert_eq!((judged.verdict, judged.gained), ("gain", 1));
    }

    #[test]
    fn a_cut_run_or_a_failed_baseline_rejects_nothing() {
        let missed = report(&[("a", MISSED)]);
        assert_eq!(judge(&missed, Some(&missed), true).verdict, "no gain");
        assert_eq!(judge(&missed, Some(&missed), false).verdict, "unmeasured");
        let broken = Report::read(&[outcomes("Failure", &[])]).unwrap();
        assert_eq!(judge(&broken, None, true).verdict, "unmeasured");
        let none = Report::read(&[]).unwrap();
        assert_eq!(judge(&missed, Some(&none), true).verdict, "unmeasured");
    }

    #[test]
    fn the_workflow_names_each_artifact_as_the_verdict_reads_it() {
        let text = crate::util::read_repo_file(".github/workflows/test-mutants.yml").unwrap();
        let name = "name: mutants-${{ matrix.job.arm }}-${{ matrix.job.shard }}\n";
        assert!(text.contains(name));
    }

    #[test]
    fn the_verdict_reads_each_shard_and_sees_a_lost_one() {
        let dir = smop::fs::temp_dir().unwrap();
        let jobs = matrix(PER_SHARD + 1, false);
        let shard = dir.path().join("mutants-new-0/mutants.out");
        std::fs::create_dir_all(&shard).unwrap();
        std::fs::write(
            shard.join("outcomes.json"),
            outcomes("Success", &[("a", MISSED)]),
        )
        .unwrap();
        let (report, whole) = read_arm(dir.path(), &jobs, Arm::New).unwrap();
        assert!(report.baseline_ok && !whole);
        let text = summary(&judge(&report, None, whole), whole);
        assert!(
            text.contains("unmeasured") && text.contains("- `a`"),
            "{text}"
        );
    }
}
