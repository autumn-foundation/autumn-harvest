## The replication module splits into files (issue #2897)

`crates/autumn-harvest/src/replication.rs` held 5,273 lines. It is now the
directory `crates/autumn-harvest/src/replication/`. Four files hold the part
that needs no database: the generation and lag readings, the DR
configuration, the fence registry and the identifier quoting. The old inline
`mod db` becomes `replication/db/`, with one file for each concern: the
generation row, the pass locks and backends, the fenced connections, the
pass guard, the colocated-group fences, the checked passes, the persist
fence, the DR marker probe, the startup pin, the lag views, the watermark
trail and the sequence advance. The trailing test module moves verbatim to
`replication/tests.rs`. Each file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads.
- A `super::` path in the database code is now `super::super::`, because
  that code sits one module deeper.
- Each file lists its imports.

The guards that read the module as text follow the code. The decision owner
ADR guard reads `replication/db/fence_assert.rs` and
`replication/db/generation.rs`. The Ledger catalog splits into one catalog
for each file under `docs/ledger/autumn-harvest/replication/db/`.

The module has no coverage floor key, so no floor moves. Its unit tests now
sit in a file named `tests.rs`, which cargo-llvm-cov leaves out by default.
So the measured line coverage of the module drops, as it did for `worker/`
(issue #2846).
