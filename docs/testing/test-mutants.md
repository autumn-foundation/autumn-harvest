# Mutants against changed database tests

`.github/workflows/test-mutants.yml` answers one question about a pull request:
does a changed database test catch a fault that its old version misses? It
reports only. No job waits for it, and a weak test does not fail it.

## Why it runs on a hosted runner

The mutant gate of the coding agents runs on a machine with 8 GB. One compiler
takes 8.7 GB for the `integration` test with the `db` feature, so that gate
measures the tests without a database only. A hosted runner has 16 GB and
Docker.

## When it runs

It runs on a pull request to `trunk-dev` that is not a draft and that changes a
file in `crates/autumn-harvest/tests/integration/`. It measures a changed module
only if the module has a `linux` row in `.github/ci/integration-suites.txt`.
The pull request must also change a function in `crates/autumn-harvest/src`,
because the mutants come from the changed functions. Any other pull request
ends after the plan. A pull request that changes the run itself also gets a plan. A new commit cancels the run of the old one.

## What it does

1. **Plan.** `cargo xtask ci test-mutants plan` lists the mutants and writes the
   job matrix.
2. **Arms.** The arm `new` has the tests of the head. The arm `old` has the
   tests of the fork point. Both have the source of the head. Each arm runs the
   changed modules on each mutant. If all changed modules are new, there is no
   `old` arm.
3. **Verdict.** The `Test mutants verdict` job compares both arms. The result is
   in its job summary.

| Verdict | Meaning |
|---|---|
| `gain` | The new tests catch a mutant that the old tests miss, and lose none. |
| `no gain` | The new tests lose a kill, or a complete run shows no new one. |
| `unmeasured` | The tests fail with no mutant, or too few mutants ran to tell. |

## Limits

- Only the changed modules run, because the whole database suite takes hours
  for one mutant. So a `gain` can be a fault that another test file already
  catches.
- A pull request that changes tests and no source is not measured.
- The tool mutates whole changed functions, not only the changed lines.
- Each shard has a time limit. A mutant that did not run is not counted, and the
  summary says so.

## The alias `HarvestResult`

The tool reads a type by its name, and it does not know this alias. For a
function that returns it, the tool writes only bodies that never compile, such
as `HarvestResult::new(...)`. So each job works in a worktree of its own, where
return types say `Result` instead. Then the tool writes bodies such as
`Ok(vec![])`. The summary shows the name of the source.

`.cargo/mutants.toml` leaves out the bodies that never compile. Any other run of
the tool in this repository then spends no build on them.

## Run it on your machine

```sh
cargo install cargo-mutants --version 27.1.0 --locked
cargo xtask ci test-mutants plan --base origin/trunk-dev
```

Both steps read the commits, not your uncommitted changes, and leave your work
tree alone. The `arm` step needs Docker or `HARVEST_TEST_DATABASE_URL`, and
about 9 GB for one compiler. Set `CARGO_BUILD_JOBS=1`.
