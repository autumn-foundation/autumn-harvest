//! Guard for the nightly fuzz workflow (issue #1835). No DB, no feature gate.
//!
//! `fuzz-nightly.yml` must fuzz every target on a cron. It must restore the
//! corpus artifact before the run and upload it after the run, also after a
//! crash. A
//! failed scheduled run must open an issue. The target lists in
//! `fuzz/Cargo.toml`, `cargo xtask dev fuzz-smoke` and the workflow must
//! agree. So must the nightly toolchain that the smoke run and the workflow
//! pin. `xtask/src/dev/fuzz_smoke.rs` holds the list and the pin of the smoke run.

use std::collections::BTreeSet;

use super::ci_run_coverage::{
    DRAFT_SKIP, alerts_on_scheduled_failure, dated_nightly, parse_workflow, parse_workflow_text,
    repo_root, runs_on_every_schedule, steps, str_at, ungated, workflow_crons,
};

const FUZZ_CARGO_TOML: &str = include_str!("../../../../fuzz/Cargo.toml");
const FUZZ_SMOKE_RS: &str = include_str!("../../../../xtask/src/dev/fuzz_smoke.rs");
const FUZZ_RS: &str = include_str!("../../../../xtask/src/ci/fuzz.rs");
const NIGHTLY: &str = ".github/workflows/fuzz-nightly.yml";
const CI: &str = ".github/workflows/ci.yml";

/// The path that the upload step must name.
const CORPUS_PATH: &str = "fuzz/corpus/${{ matrix.target }}";

/// The artifact name that the upload step must use.
const CORPUS_ARTIFACT: &str = "fuzz-corpus-${{ matrix.target }}";

/// The step that restores the corpus.
const RESTORE_RUN: &str = "cargo xtask ci fuzz restore";

/// The step that fuzzes the target.
const FUZZ_RUN: &str = "cargo xtask ci fuzz run";

/// The `name` of each `[[bin]]` in `fuzz/Cargo.toml`.
fn cargo_targets(toml: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut in_bin = false;
    for line in toml.lines().map(str::trim) {
        if line.starts_with('[') {
            in_bin = line == "[[bin]]";
            continue;
        }
        if in_bin && let Some(value) = line.strip_prefix("name = ") {
            out.insert(value.trim_matches('"').to_string());
        }
    }
    out
}

/// The entries of the `TARGETS` array in `xtask/src/dev/fuzz_smoke.rs`.
fn smoke_targets(source: &str) -> BTreeSet<String> {
    let start = source
        .find("pub const TARGETS")
        .expect("fuzz_smoke.rs declares TARGETS");
    let body = &source[start..];
    let open = body.find("= [").expect("TARGETS is an array") + "= [".len();
    let end = body[open..].find(']').expect("the TARGETS array closes");
    body[open..open + end]
        .split(',')
        .map(|entry| entry.trim().trim_matches('"'))
        .filter(|entry| !entry.is_empty())
        .map(str::to_string)
        .collect()
}

/// The `DEFAULT_TOOLCHAIN` of `xtask/src/dev/fuzz_smoke.rs`, which
/// `FUZZ_TOOLCHAIN` overrides.
fn smoke_toolchain(source: &str) -> &str {
    let marker = "pub const DEFAULT_TOOLCHAIN: &str = \"";
    let start = source
        .find(marker)
        .expect("fuzz_smoke.rs defaults FUZZ_TOOLCHAIN");
    let rest = &source[start + marker.len()..];
    &rest[..rest.find('"').expect("the default closes")]
}

/// The `matrix.target` list of a job.
fn matrix_targets(job: &serde_yaml::Value) -> BTreeSet<String> {
    job.get("strategy")
        .and_then(|s| s.get("matrix"))
        .and_then(|m| m.get("target"))
        .and_then(serde_yaml::Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(serde_yaml::Value::as_str)
        .map(str::to_string)
        .collect()
}

/// True when a job restores the corpus before it fuzzes and saves it after.
///
/// The corpus lives in a run artifact, not in the actions cache. The CI
/// build caches fill the cache, and GitHub evicted a corpus entry within
/// minutes. `cargo xtask ci fuzz restore` downloads the newest artifact of
/// the same name. It skips artifacts of a fork run, so a fork cannot seed
/// the nightly. Its unit tests prove that, and the fuzz step reads the seeds
/// (see [`the_fuzz_commands_keep_the_corpus_cycle`]). It needs `actions:
/// read`. The upload must run also after a
/// failed step, so a crash does not discard the corpus that the run grew. It
/// must overwrite, so a re-run attempt can upload again. The fuzz step must
/// not hide its own failure.
fn persists_the_corpus(job: &serde_yaml::Value) -> bool {
    let steps = steps(job);
    let restore = steps
        .iter()
        .position(|s| str_at(s, &["run"]).trim() == RESTORE_RUN);
    let save = steps.iter().position(|s| {
        str_at(s, &["uses"]).starts_with("actions/upload-artifact@")
            && str_at(s, &["with", "path"]) == CORPUS_PATH
            && str_at(s, &["with", "name"]) == CORPUS_ARTIFACT
    });
    let fuzz = steps
        .iter()
        .position(|s| ungated(s) && str_at(s, &["run"]).trim() == FUZZ_RUN);
    let (Some(r), Some(sv)) = (restore, save) else {
        return false;
    };
    let upload = steps[sv];
    let overwrites = upload
        .get("with")
        .and_then(|w| w.get("overwrite"))
        .and_then(serde_yaml::Value::as_bool)
        == Some(true);
    str_at(job, &["env", "TARGET"]) == "${{ matrix.target }}"
        && str_at(job, &["permissions", "actions"]) == "read"
        && str_at(upload, &["if"]).contains("always()")
        && overwrites
        && fuzz.is_some_and(|f| r < f && f < sv)
}

/// True when a failed corpus download does not fail the run.
///
/// The corpus is a cache. A download can fail for a reason outside the
/// code, such as an artifact quota. Then the run fuzzes from the seeds,
/// and it does not save that corpus. Otherwise the next run would restore
/// the small corpus and lose the grown one.
fn tolerates_a_lost_corpus(job: &serde_yaml::Value) -> bool {
    let steps = steps(job);
    let restore = steps
        .iter()
        .find(|s| str_at(s, &["run"]).trim() == RESTORE_RUN);
    let save = steps.iter().find(|s| {
        str_at(s, &["uses"]).starts_with("actions/upload-artifact@")
            && str_at(s, &["with", "name"]) == CORPUS_ARTIFACT
    });
    let (Some(restore), Some(save)) = (restore, save) else {
        return false;
    };
    str_at(restore, &["id"]) == "restore"
        && str_at(save, &["if"]).contains("steps.restore.outputs.lost != 'true'")
}

/// `xtask/src/ci/fuzz.rs` keeps each part of the corpus cycle that the
/// workflow no longer spells out.
///
/// The restore reads only artifacts of this repository, and a failed listing
/// or download writes `lost=true` instead of failing. The fuzz step reads the
/// corpus and the seeds. The artifact name matches the upload step.
#[test]
fn the_fuzz_commands_keep_the_corpus_cycle() {
    for needle in [
        "pub const ARTIFACT_PREFIX: &str = \"fuzz-corpus-\";",
        "\"head_repository_id\"",
        "repo == repo_id",
        ".args([\"run\", \"download\",",
        "append_github_output(\"lost\", \"true\")",
        "return lost(corpus, \"could not list the corpus artifacts\");",
        "\"could not download the corpus of run {run_id}\"",
        "corpus_dirs(&fuzz_dir, &target)",
        ".args([\"fuzz\", \"run\", &target])",
    ] {
        assert!(
            FUZZ_RS.contains(needle),
            "xtask/src/ci/fuzz.rs must keep `{needle}`"
        );
    }
    assert!(
        CORPUS_ARTIFACT.starts_with("fuzz-corpus-"),
        "the upload name must use the prefix that the restore reads"
    );
}

#[test]
fn fuzz_target_lists_agree() {
    let cargo = cargo_targets(FUZZ_CARGO_TOML);
    assert!(
        cargo.contains("fuzz_replay"),
        "fuzz/Cargo.toml must declare the `fuzz_replay` target; found {cargo:?}"
    );
    assert_eq!(
        smoke_targets(FUZZ_SMOKE_RS),
        cargo,
        "xtask/src/dev/fuzz_smoke.rs TARGETS must list every fuzz/Cargo.toml [[bin]]"
    );
    let doc = parse_workflow(NIGHTLY);
    assert_eq!(
        matrix_targets(&doc["jobs"]["fuzz"]),
        cargo,
        "{NIGHTLY} must fuzz every fuzz/Cargo.toml [[bin]]"
    );
}

/// The workflow and the smoke run fuzz with one dated nightly. A newer nightly
/// can fail to compile the crate, so the pin must be a date.
#[test]
fn fuzz_toolchain_pins_agree() {
    let doc = parse_workflow(NIGHTLY);
    let pinned = str_at(&doc, &["env", "FUZZ_TOOLCHAIN"]);
    assert!(
        dated_nightly(pinned),
        "{NIGHTLY} must pin `env.FUZZ_TOOLCHAIN: nightly-YYYY-MM-DD`; found {pinned:?}"
    );
    assert_eq!(
        smoke_toolchain(FUZZ_SMOKE_RS),
        pinned,
        "xtask/src/dev/fuzz_smoke.rs must default to the nightly that {NIGHTLY} pins"
    );
    let installs = steps(&doc["jobs"]["fuzz"]).iter().any(|s| {
        str_at(s, &["uses"]).starts_with("dtolnay/rust-toolchain@")
            && str_at(s, &["with", "toolchain"]) == "${{ env.FUZZ_TOOLCHAIN }}"
    });
    assert!(installs, "the `fuzz` job must install `env.FUZZ_TOOLCHAIN`");
}

/// The manual smoke job of `ci.yml` fuzzes with the same dated nightly.
///
/// It once installed `toolchain: nightly`. The newest nightly could not
/// build the crate, so each manual run of the CI workflow failed in this
/// job before any fuzzing.
#[test]
fn the_manual_smoke_job_uses_the_pinned_nightly() {
    let pinned_doc = parse_workflow(NIGHTLY);
    let pinned = str_at(&pinned_doc, &["env", "FUZZ_TOOLCHAIN"]);

    let ci = parse_workflow(CI);
    let job = &ci["jobs"]["fuzz-smoke"];
    assert_eq!(
        str_at(job, &["env", "FUZZ_TOOLCHAIN"]),
        pinned,
        "the `fuzz-smoke` job of {CI} must pin the nightly that {NIGHTLY} pins"
    );
    let installs = steps(job).iter().any(|s| {
        str_at(s, &["uses"]).starts_with("dtolnay/rust-toolchain@")
            && str_at(s, &["with", "toolchain"]) == "${{ env.FUZZ_TOOLCHAIN }}"
    });
    assert!(
        installs,
        "the `fuzz-smoke` job must install `env.FUZZ_TOOLCHAIN`"
    );
    let unpinned = steps(job)
        .iter()
        .any(|s| str_at(s, &["run"]).contains("cargo +nightly "));
    assert!(
        !unpinned,
        "the `fuzz-smoke` job must fuzz with `+${{FUZZ_TOOLCHAIN}}`, not `+nightly`"
    );
    // `cargo xtask dev fuzz-smoke` reads `FUZZ_TOOLCHAIN` and runs
    // `cargo +<toolchain> fuzz run` on each target.
    let fuzzes = steps(job)
        .iter()
        .any(|s| str_at(s, &["run"]).trim() == "cargo xtask dev fuzz-smoke");
    assert!(
        fuzzes,
        "the `fuzz-smoke` job must run `cargo xtask dev fuzz-smoke`"
    );
}

#[test]
fn fuzz_nightly_runs_on_a_cron_with_a_persisted_corpus() {
    let doc = parse_workflow(NIGHTLY);
    assert!(
        !workflow_crons(&doc).is_empty(),
        "{NIGHTLY} must have an `on.schedule` cron"
    );
    let fuzz = &doc["jobs"]["fuzz"];
    assert!(
        runs_on_every_schedule(fuzz),
        "the `fuzz` job must have no `continue-on-error` and no `if` but the draft-skip"
    );
    assert!(
        persists_the_corpus(fuzz),
        "the `fuzz` job must download the {CORPUS_ARTIFACT} artifact of a run of this \
         repository, fuzz with corpus/ and seeds/, then upload {CORPUS_PATH} with \
         `if: always()` and `overwrite: true`"
    );
    assert!(
        alerts_on_scheduled_failure(&doc["jobs"]["alert"], &["fuzz"]),
        "the `alert` job must open an issue when a scheduled `fuzz` run fails"
    );
    assert!(
        tolerates_a_lost_corpus(fuzz),
        "a failed corpus download must not fail the `fuzz` job, and that run \
         must not save its corpus"
    );
}

/// Self-test: each missing part of the corpus cycle fails the check.
#[test]
fn corpus_check_rejects_a_broken_cycle() {
    let head =
        "    env:\n      TARGET: ${{ matrix.target }}\n    permissions:\n      actions: read\n";
    let restore = "      - id: restore\n        run: cargo xtask ci fuzz restore\n";
    let fuzz = "      - run: cargo xtask ci fuzz run\n";
    let save = "      - uses: actions/upload-artifact@v4\n        if: always()\n        with:\n          \
                name: fuzz-corpus-${{ matrix.target }}\n          path: fuzz/corpus/${{ matrix.target }}\n          \
                overwrite: true\n";
    let job = |head: &str, steps: &str| {
        let text = format!("jobs:\n  fuzz:\n    runs-on: x\n{head}    steps:\n{steps}");
        let doc = parse_workflow_text(&text).expect("synthetic workflow must parse");
        persists_the_corpus(&doc["jobs"]["fuzz"])
    };
    assert!(job(head, &format!("{restore}{fuzz}{save}")));
    assert!(!job(head, &format!("{fuzz}{save}")), "no restore");
    assert!(!job(head, &format!("{restore}{fuzz}")), "no save");
    assert!(!job(head, &format!("{save}{fuzz}{restore}")), "wrong order");
    let no_read = head.replace("    permissions:\n      actions: read\n", "");
    assert!(
        !job(&no_read, &format!("{restore}{fuzz}{save}")),
        "no `actions: read`"
    );
    let other_restore = restore.replace("fuzz restore", "fuzz build");
    assert!(
        !job(head, &format!("{other_restore}{fuzz}{save}")),
        "a step that restores nothing"
    );
    let other_name = save.replace("name: fuzz-corpus-", "name: corpus-");
    assert!(
        !job(head, &format!("{restore}{fuzz}{other_name}")),
        "an upload name that the restore never reads"
    );
    let skipped_on_crash = save.replace("        if: always()\n", "");
    assert!(
        !job(head, &format!("{restore}{fuzz}{skipped_on_crash}")),
        "an upload that a crash skips"
    );
    let no_overwrite = save.replace("          overwrite: true\n", "");
    assert!(
        !job(head, &format!("{restore}{fuzz}{no_overwrite}")),
        "an upload that a re-run attempt cannot repeat"
    );
    let no_fuzz = fuzz.replace("fuzz run", "fuzz cmin");
    assert!(
        !job(head, &format!("{restore}{no_fuzz}{save}")),
        "no fuzz step"
    );
    let soft_fuzz = format!("{fuzz}        continue-on-error: true\n");
    assert!(
        !job(head, &format!("{restore}{soft_fuzz}{save}")),
        "a fuzz step that hides a crash"
    );
}

/// The `on.pull_request.paths` filter of a workflow.
fn pr_paths(doc: &serde_yaml::Value) -> Vec<&str> {
    doc.get("on")
        .and_then(|on| on.get("pull_request"))
        .and_then(|pr| pr.get("paths"))
        .and_then(serde_yaml::Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(serde_yaml::Value::as_str)
        .collect()
}

/// True when a filter entry matches `file`: the same path, or a `dir/**`
/// entry over it.
fn covers(paths: &[&str], file: &str) -> bool {
    paths.iter().any(|entry| {
        entry.strip_suffix("/**").map_or(*entry == file, |dir| {
            file.strip_prefix(dir)
                .is_some_and(|rest| rest.starts_with('/'))
        })
    })
}

/// Every `.rs` file under `dir`, relative to the repository root.
fn rust_files(dir: &str) -> Vec<String> {
    let root = repo_root();
    let mut out = Vec::new();
    let mut todo = vec![root.join(dir)];
    while let Some(path) = todo.pop() {
        for entry in std::fs::read_dir(&path).expect("the source directory is readable") {
            let path = entry.expect("a directory entry").path();
            if path.is_dir() {
                todo.push(path);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let rel = path.strip_prefix(&root).expect("under the repository root");
                out.push(rel.to_string_lossy().replace('\\', "/"));
            }
        }
    }
    out
}

/// The fuzz targets link the whole `autumn-harvest` crate. `fuzz_replay`
/// drives the replayer, the codecs and the workflow context. So a change to
/// any of its source files, or to the manifests that set its dependencies,
/// must run the PR campaign.
#[test]
fn a_change_to_the_crate_source_runs_the_pr_campaign() {
    let doc = parse_workflow(NIGHTLY);
    let paths = pr_paths(&doc);
    let files = rust_files("crates/autumn-harvest/src");
    assert!(
        files
            .iter()
            .any(|f| f == "crates/autumn-harvest/src/replay/mod.rs"),
        "the walk must find the replayer"
    );
    let missed: Vec<&String> = files.iter().filter(|f| !covers(&paths, f)).collect();
    assert!(
        missed.is_empty(),
        "{NIGHTLY} `on.pull_request.paths` must cover {missed:?}"
    );
    // The root manifest and lockfile set the crate's dependencies.
    for manifest in [
        "Cargo.toml",
        "Cargo.lock",
        "crates/autumn-harvest/Cargo.toml",
    ] {
        assert!(
            covers(&paths, manifest),
            "{NIGHTLY} `on.pull_request.paths` must cover {manifest}"
        );
    }
}

/// Self-test: the path check reads both entry shapes, and the old filter
/// misses the replayer.
#[test]
fn path_check_rejects_a_filter_without_the_replayer() {
    let old = [
        "crates/autumn-harvest/src/event.rs",
        "crates/autumn-harvest/src/fuzzing.rs",
    ];
    assert!(covers(&old, "crates/autumn-harvest/src/event.rs"));
    assert!(!covers(&old, "crates/autumn-harvest/src/replay.rs"));
    let new = ["crates/autumn-harvest/src/**"];
    assert!(covers(&new, "crates/autumn-harvest/src/replay.rs"));
    assert!(covers(&new, "crates/autumn-harvest/src/replay/matcher.rs"));
    assert!(!covers(&new, "autumn-harvest/srcx/lib.rs"));
    let text = "on:\n  pull_request:\n    paths:\n      - \"a/**\"\n      - b.rs\n";
    let doc = parse_workflow_text(text).expect("synthetic workflow must parse");
    assert_eq!(pr_paths(&doc), vec!["a/**", "b.rs"]);
}

/// Self-test: only the draft-skip `if` may gate the fuzz job.
#[test]
fn schedule_gate_accepts_only_the_draft_skip() {
    let job = |extra: &str| {
        let text = format!("jobs:\n  fuzz:\n    runs-on: x\n{extra}");
        let doc = parse_workflow_text(&text).expect("synthetic workflow must parse");
        runs_on_every_schedule(&doc["jobs"]["fuzz"])
    };
    assert!(job(""));
    assert!(job(&format!("    if: {DRAFT_SKIP}\n")));
    assert!(!job("    if: github.event_name == 'workflow_dispatch'\n"));
    assert!(!job("    continue-on-error: true\n"));
}

/// Self-test: the target parsers read the shapes the files use.
#[test]
fn target_parsers_read_the_file_shapes() {
    let toml = "[package]\nname = \"pkg\"\n\n[[bin]]\nname = \"a\"\npath = \"a.rs\"\n\n\
                [profile.release]\ndebug = 1\n\n[[bin]]\nname = \"b\"\n";
    assert_eq!(
        cargo_targets(toml),
        BTreeSet::from(["a".to_string(), "b".to_string()])
    );
    let source = "pub const TARGETS: [&str; 2] = [\n    \"a\",\n    \"b\",\n];\n\
                  pub const DEFAULT_TOOLCHAIN: &str = \"nightly-2026-01-02\";\n";
    assert_eq!(smoke_toolchain(source), "nightly-2026-01-02");
    assert_eq!(
        smoke_targets(source),
        BTreeSet::from(["a".to_string(), "b".to_string()])
    );
}
