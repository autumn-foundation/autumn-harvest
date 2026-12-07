## The audit export module splits into files (issue #2900)

`crates/autumn-harvest/src/audit_export.rs` held 5,702 lines. It is now the
directory `crates/autumn-harvest/src/audit_export/`. There is one file for
each concern: the wire shape, the sink seam, the pure decisions, the builder
and runtime configuration, the claim, the lazy claim-scan index,
decommission, the outcome, status, redrive, the scanner and the dedicated
export task. The trailing test module moves verbatim to
`audit_export/tests.rs`. Each file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  method that the tests call.
- `mod.rs` re-exports each `pub` and `pub(crate)` item, so every public path
  stays the same.
- Each file lists its imports. A doc link to an item in another file names
  its path.

The guards that read the exporter as text follow the code. The
`audit_export_docs` guards read every file of the module, with `mod.rs`
first. The scanner liveness guard names `audit_export/checker.rs`. The
Ledger catalog splits into one catalog for each file under
`docs/ledger/autumn-harvest/audit_export/`.

The module has no coverage floor. `cargo-llvm-cov` skips `tests.rs`, so the
workspace report loses about 1,350 test lines.
