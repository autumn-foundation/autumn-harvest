## Member crates move under `crates/` (issue #2822)

The ten member crates now sit under `crates/`: `autumn-harvest`,
`autumn-harvest-agent`, `-cli`, `-conformance`, `-macros`, `-plugin`,
`-redis`, `-sandbox-guest`, `-sqlite` and `-verify`. The root `Cargo.toml`
stays a virtual manifest, and its `members` list points at the new paths.
`xtask/`, `examples/`, `fuzz/`, `formal/` and `benchmarks/` stay at the
root.

The move is structural only. No crate is renamed, no dependency changes,
and no code changes beyond paths. `git mv` keeps history, so
`git log --follow crates/autumn-harvest/src/queue.rs` reaches the old path.

Every hardcoded path follows the move: the CI workflows, the xtask gates,
`deny.toml`, the Ledger profiles, the Verus mirrors, the license symlinks,
the fuzz and assay manifests, and the docs links. A `CARGO_MANIFEST_DIR`
path that leaves a crate gains one `..`, and a repository-root helper gains
one `parent()` hop.

The Ledger catalog keeps its layout. `docs/ledger/autumn-harvest/queue.toml`
still profiles `crates/autumn-harvest/src/queue.rs`, because
`catalog_path` drops the `crates/` prefix. A census frame now records the
repository-relative `crates/<crate>/src/...` path.

Released history keeps the old paths: `CHANGELOG.md`, `RELEASE_NOTES.md`
and `docs/perf-artifacts/` describe the tree as it was at each run.
