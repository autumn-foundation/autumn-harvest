## The scheduler module splits into files (issue #2886)

`crates/autumn-harvest/src/scheduler.rs` held 11,477 lines. It is now the
directory `crates/autumn-harvest/src/scheduler/`. There is one file for each
concern: the runtime, registration, shard routing, the tick, DAG schedules,
schedule rows, updates, the fire path, overdue detection, catchup, overlap,
the buffered drain and the failure counter. The trailing test module moves
verbatim to `scheduler/tests.rs`. Each file starts with a one-line `//!`
summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs` re-exports
  it as `pub(crate)`.
- Each file lists its imports.

The guards that read the scheduler as text follow the code. The source scan
of `codec_rotation.rs` reads `crate::module_source("scheduler")`. The fire-id
self-scan reads `tick_one.rs` and `buffered_drain.rs`. The scanner liveness,
retry override and concurrency override guards name the new files. The
Ledger catalog splits into one catalog for each file under
`docs/ledger/autumn-harvest/scheduler/`.

The coverage key of the module is now `crates/autumn-harvest/src/scheduler/`.
`cargo-llvm-cov` skips `tests.rs`, so the floor comes from a run on the
branch.
