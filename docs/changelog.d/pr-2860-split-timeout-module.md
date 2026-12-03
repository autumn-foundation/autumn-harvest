## The timeout module splits into files (issue #2859)

`crates/autumn-harvest/src/timeout.rs` held 9,002 lines. It is now the
directory `crates/autumn-harvest/src/timeout/`. There is one file for each
concern: the query builders, the scan lanes, the row locks, each enforcer,
the three external outbox enforcers, the pass and the checker tasks. The
trailing test module moves verbatim to `timeout/tests.rs`. Each file starts
with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs` re-exports
  it as `pub(crate)`.
- Each file lists its imports.

The guards that read the timeout scanner as text follow the code. The source
scans of `codec_rotation.rs` and `queue_pause.rs` and the lock-order
self-scan read `crate::module_source("timeout")`. The self-scan bounds each
function at its closing brace, because a `pub(super)` function no longer
starts with `async fn`. The lifecycle table, the scanner liveness guard and
ADR 0009 name the file that now holds their function. The Ledger catalog
splits into one catalog for each file under
`docs/ledger/autumn-harvest/timeout/`.

The coverage key of the module is now `crates/autumn-harvest/src/timeout/`.
`cargo-llvm-cov` skips `tests.rs`, so the floor comes from a run on the
branch.
