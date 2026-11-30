## The worker module splits into files (issue #2833)

`crates/autumn-harvest/src/worker.rs` held 63,285 lines. It is now the
directory `crates/autumn-harvest/src/worker/`, with one file for each
concern: the handler registry, the activity task path, the workflow task
path, continue-as-new, child workflows, capability misses, the dispatch
loop, the samplers and so on. The trailing test module moves verbatim to
`worker/tests.rs`. Each file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name
or signature changes. The other edits are visibility, imports and paths:

- A private item that a sibling file uses is `pub(super)`.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs`
  re-exports it as `pub(crate)`. So `clippy::redundant_pub_crate` stays
  quiet, and every caller outside the module keeps its path.
- Each file lists its imports. `clippy::wildcard_imports` rejects
  `use super::*` outside a test module.
- An inline test module moves to the end of its file, for
  `clippy::items_after_test_module`.

The guards that read the worker as text follow the code. The source scans
of `codec_rotation.rs` and `mutex.rs` read `worker::joined_source`, every
worker file joined, so they still scan the whole module. The other guards
name the file that now holds their line. The Ledger catalog moves to
`docs/ledger/autumn-harvest/worker/`, one TOML file for each source file.
The coverage floor of the worker moves to the key
`crates/autumn-harvest/src/worker/`. A baseline key that ends in `/` now
sums the rows of each file under it.

The build and clippy pass with each feature combination that CI builds.
