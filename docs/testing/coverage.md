# Test coverage

The nightly workflow `.github/workflows/coverage-nightly.yml` measures line
and branch coverage (issue #1818). A ratchet stops coverage of the critical
modules from dropping.

## What the nightly measures

- **`unit`** runs the `autumn-harvest` lib tests with `--all-features`.
- **`db`** runs every `linux` row of `.github/ci/integration-suites.txt`.
  It shards by row ordinal, with the shard count of `test-db-linux`.
  That CI job itself runs the rows from one nextest archive and
  partitions them by test hash. See
  [`ci-db-archive.md`](ci-db-archive.md).
- **`report`** merges the LCOV file of each job. It publishes the
  `coverage-report` artifact and the run summary.

The test jobs use a dated nightly, because branch coverage needs
`-Zcoverage-options=branch`. The workflow sets `RUSTUP_TOOLCHAIN`, which
wins over `rust-toolchain.toml`. The pin is the one in `fuzz-nightly.yml`.

The nightly does not measure these tests:

- the `linuxpart` and `allos` manifest rows;
- the no-DB `integration` run and the `dst` simulation binary;
- the lib tests of crates other than `autumn-harvest`;
- the property suites and the doctests.

A crate other than `autumn-harvest` shows only the coverage that the DB
rows give. So the numbers are a lower bound.

## Read the report

Open the run summary, or download the `coverage-report` artifact. It holds
these files:

| File | Content |
|---|---|
| `coverage.lcov` | The merged LCOV data. Load it into an editor plugin or `genhtml`. |
| `summary.json` | Line and branch counts and percentages for each source file. |
| `summary.md` | The critical modules against their floors, each crate, and each file. |

A module is one source file. A line counts as covered when a test runs it
once or more. A branch side counts as covered when a test takes it once or
more.

The branch percent can be lower than `cargo llvm-cov report` shows. The
JSON export does not mark a folded branch side, so the script counts it as
not taken. The difference is the same each night, so the ratchet is not
affected.

## The ratchet

`.github/ci/coverage-baseline.json` records a line floor and a branch floor
for each critical module:

- `crates/autumn-harvest/src/codec_rotation.rs`
- `crates/autumn-harvest/src/erase.rs`
- `crates/autumn-harvest/src/poison_pill.rs`
- `crates/autumn-harvest/src/queue/`
- `crates/autumn-harvest/src/scheduler/`
- `crates/autumn-harvest/src/timeout/`
- `crates/autumn-harvest/src/worker/`

A name that ends in `/` is a directory module. Its row sums the counts of
each file under it, so a file that becomes a directory keeps its floor.

The `report` job fails when one of these conditions is true:

- A module is below its floor minus `tolerance` points.
- A module has no coverage data. A moved file must move its floor too.
- A module has a branch floor but no branch data.

The ratchet runs only when every test job passed. A failed test cuts
coverage short, so a drop in that run is noise. The summary of such a run
shows "Ratchet skipped", and the failed job fails the run. A shard that
fails every night therefore turns the gate off. Fix that shard first.

The ratchet step also reads the merged LCOV. For each failed module, its log
lists the missed lines of each file, most missed first. That list names the
code that needs a test.

A failed scheduled run opens the issue "Coverage nightly: a scheduled run
failed", or comments on it. The comment names the result of each job.

The global `tolerance` is 0.5 points. A module can set its own
`tolerance`, up to 2 points. `erase.rs` and `poison_pill.rs` use 1.5,
because one branch there is worth more than one point.

The first floors come from the first complete run of the PR that added the
nightly. The later runs of that PR check them against the tolerance.

### Raise a floor

The summary shows "A floor can rise" when a module is above its floor. Use
a run in which every test job passed. Download `summary.json` from that run
and run this command:

```sh
cargo xtask ci coverage ratchet --update \
  --baseline .github/ci/coverage-baseline.json --summary summary.json
```

`--update` never lowers a floor. Commit the new baseline in its own PR, with
the run link. Such a PR runs no DB shard. Start the workflow by hand on the
branch to check the new floors.

### Lower a floor

Lower a floor only when code leaves the module, or when a test moves to a
suite that the nightly does not measure. Edit the baseline by hand and
state the reason in the PR.

`cargo-llvm-cov` ignores each file named `tests.rs` or `*_tests.rs` by
default. An inline `#[cfg(test)]` module counts, because it is part of its
source file. So a split that moves inline tests into a `tests.rs` file
lowers the line coverage of the module, but no code loses a test. Measure
the module again after such a split, and set its floor from the new run.
The `worker.rs` split (#2836) moved 10,348 test lines out of the report.
Its floor went from 92.02 to 90.07 (#2846).
The `timeout.rs` split (#2860) moved 1,868 test lines out. Its line floor
went from 93.15 to 91.79. Its branch floor passed and stays.
The `queue.rs` split (#2888) moved 6,959 test lines out. Its line floor
went from 98.11 to 97.09. Its branch floor passed and stays.
The `scheduler.rs` split (#2892) moved 3,330 test lines out. Its line
floor went from 90.66 to 88.36. Its branch floor passed and stays.

### Add or remove a critical module

Edit the baseline and `CRITICAL` in `coverage_nightly_wiring.rs` in one PR.
The guard requires the two lists to match.

## Run it locally

The LCOV exporter of LLVM 23 crashes on `worker.rs`. Export JSON and
convert it, as the workflow does.

Install the tools once:

```sh
export RUSTUP_TOOLCHAIN="$(sed -n 's/^  RUSTUP_TOOLCHAIN: //p' .github/workflows/coverage-nightly.yml)"
rustup toolchain install "$RUSTUP_TOOLCHAIN" --component llvm-tools-preview
cargo install cargo-llvm-cov --locked --version 0.9.1
```

Measure the lib tests. The `clean` step removes old profile data:

```sh
cargo llvm-cov clean --workspace
cargo llvm-cov --branch --no-report -p autumn-harvest --all-features --lib
cargo llvm-cov report --branch --json --output-path unit.json
cargo xtask ci coverage convert unit.json --root "$PWD" --output unit.lcov
```

Measure one DB shard too. The DB suites need Docker. Without the shard
variables, the runner runs every row, which takes hours. Build `xtask`
before `show-env`, and run the built binary after it. Otherwise the
coverage environment instruments `xtask` too, and its code joins the
report. Copy the binary out of `target`. `cargo llvm-cov clean
--workspace` runs `cargo clean` on each workspace package, so it deletes
`target/debug/xtask`:

```sh
cargo build --quiet --package xtask
cp target/debug/xtask /tmp/xtask
coverage_env="$(cargo llvm-cov show-env --sh --branch)"
eval "$coverage_env"
cargo llvm-cov clean --workspace
SEMAPHORE_SHARD_COUNT=21 SEMAPHORE_SHARD_INDEX=0 \
  HARVEST_DEV_REQUIRE_POSTGRES=1 HARVEST_TEST_REQUIRE_REDIS=1 \
  /tmp/xtask ci run-suites run linux
cargo llvm-cov report --branch --json --output-path db.json
/tmp/xtask ci coverage convert db.json --root "$PWD" --output db.lcov
```

Then merge and summarize. The shell still holds the coverage environment,
so use the copy here too:

```sh
/tmp/xtask ci coverage merge --output merged.lcov unit.lcov db.lcov
/tmp/xtask ci coverage summary merged.lcov \
  --baseline .github/ci/coverage-baseline.json \
  --json summary.json --markdown summary.md
```

Run `cargo xtask ci coverage --self-test` after you change
`xtask/src/ci/coverage/`. The CI `lint` job runs it too.

## Guards

`crates/autumn-harvest/tests/integration/coverage_nightly_wiring.rs` checks the
workflow and the baseline. It runs with the no-DB tests. It requires a
recorded floor for each critical module, the toolchain pin of
`fuzz-nightly.yml`, and the shard count of `test-db-linux`.
