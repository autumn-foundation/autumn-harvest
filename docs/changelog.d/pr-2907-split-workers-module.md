## The workers module splits into files (issue #2903)

`crates/autumn-harvest/src/workers.rs` held 5,887 lines. It is now the
directory `crates/autumn-harvest/src/workers/`. There is one file for each
concern: registration, status, list filters, outlier state, the cohort key,
task-stats snapshots, fleet queries, drain controls and the heartbeat task.
The trailing test module moves verbatim to `workers/tests.rs`. Each file
starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file or the tests read.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs` re-exports
  it as `pub(crate)` where code outside the module uses it.
- Each file lists its imports.

The cohort-key self-scan reads `outlier.rs`, which holds `cohort_and_epoch`.
The Ledger catalog splits into one catalog for each file under
`docs/ledger/autumn-harvest/workers/`. The module has no coverage key, so no
floor moves.
