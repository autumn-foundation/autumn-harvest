## The management API module splits into files (issue #2842)

`crates/autumn-harvest-plugin/src/api.rs` held 64,501 lines. It is now the
directory `crates/autumn-harvest-plugin/src/api/`, with one file for each
route group: workflow start, signal-with-start, update-with-start, the
lifecycle routes, schedules, backfill, dead letters, queue pause, rate
limits, build routing, eligibility, the streams and so on. The router, the
auth gates and the contract tables have their own files. The trailing test
module moves verbatim to `api/tests.rs`. Each file starts with a one-line
`//!` summary. This is the second split of issue #2833.

The split is structural only. Code moves verbatim, and no behavior, name
or signature changes. The other edits are visibility, imports and paths:

- A private item that a sibling file uses is `pub(super)`. So is a private
  field or method that another file reads.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs`
  re-exports it as `pub(crate)`. So `clippy::redundant_pub_crate` stays
  quiet, and every caller outside the module keeps its path. A re-export
  that only a feature uses carries that feature's `cfg`.
- Each file lists its imports. `clippy::wildcard_imports` rejects
  `use super::*` outside a test module.
- An inline test module moves to the end of the file that holds the code
  it tests, for `clippy::items_after_test_module`.
- The four backfill statement macros and `reject_pacing_override` are
  re-exported by path, so a sibling file can call them.

The guards that read `api.rs` as text follow the code. The router guards
of `contract_regression.rs`, `codec_column_writers_guard.rs` and the
`openapi-response-coverage` audit read every file of `api/` joined, so
they still scan the whole module. `retry_override_guard.rs` scans every
file of `api/`, and `concurrency_override_guard.rs` names the files that
now hold its lines. The Ledger catalog moves to
`docs/ledger/autumn-harvest-plugin/api/`, one TOML file for each source
file.

The build and clippy pass with each feature combination that CI builds.
