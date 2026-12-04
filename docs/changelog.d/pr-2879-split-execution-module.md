## The execution module splits into files (issue #2879)

`crates/autumn-harvest/src/execution.rs` held 11,510 lines. It is now the
directory `crates/autumn-harvest/src/execution/`. There is one file for each
concern: the start parameters, start admission, the start path and its
wrappers, replace, cancel, the retry chain, pause, resume, triage,
reactivate, the parent-close cascade, terminate, the loads, business-id
resolution, the three with-start routes, rerun, the schedule runs, the
counts, the external await outcome and the unfinished handler check. Each
file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs` re-exports
  it as `pub(crate)`. Two `pub(crate)` items that no other module used are
  now `pub(super)` or private.
- Each file lists its imports. `with_start.rs` re-exports the
  `with_start_params!` macro to the two with-start routes.

The 14 inline test modules move with their code, to the end of the file
that holds their subject. No `tests.rs` is added, so `cargo-llvm-cov` still
measures every test line.

The guards that read the execution module as text follow the code. The
three source scans of `codec_rotation.rs` read
`crate::module_source("execution")`. The lifecycle table, ADR 0009 and the
two quota and timeout guards name the file that now holds their code. The
Ledger catalog splits into one catalog for each file under
`docs/ledger/autumn-harvest/execution/`.
