## The queue module splits into files (issue #2880)

`crates/autumn-harvest/src/queue.rs` held 20,731 lines. It is now the
directory `crates/autumn-harvest/src/queue/`. There is one file for each
concern: enqueue, the claim SQL macros, the claim entry points and variants,
owner mode, fairness, the rechecks, the claim fence, requeue, park and wake,
rate limits, the sweeps and the batched claim. The trailing test module
moves verbatim to `queue/tests.rs`. The inline `claim_window` module moves
to `queue/claim_window.rs`, and its tests to `queue/claim_window/tests.rs`.
Each file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs` re-exports
  it as `pub(crate)`.
- `claim_sql.rs` is declared first with `#[macro_use]`. So the claim SQL
  macros stay in scope for each module after it.
- Each file lists its imports.

The guards that read the queue as text follow the code. The two self-scans
in the test module and the `performance_docs` guard read every production
file under `queue/`. ADR 0009, the decision owner guard and the Verus
mirror markers name the file that now holds their function. The Ledger
catalog splits into one catalog for each file under
`docs/ledger/autumn-harvest/queue/`.

The coverage key of the module is now `crates/autumn-harvest/src/queue/`.
`cargo-llvm-cov` skips `tests.rs`, so the line floor comes from a run on
the branch: 97.09, down from 98.11. No production line lost a test.
