## The SQLite runtime splits into files (issue #2881)

`crates/autumn-harvest-sqlite/src/runtime.rs` held 8,409 lines. It is now
the directory `crates/autumn-harvest-sqlite/src/runtime/`. `mod.rs` keeps
the `SqliteRuntime` struct and the re-exports. The one large
`impl SqliteRuntime` block splits into one block for each concern: open,
registration, start, signals, cancel, updates, external hand-offs, reads,
schedules, purges, queries, the drivers, the decision cycle and command
application. The free functions go to their own files. The test modules
move verbatim to `runtime/tests.rs`. Each file starts with a one-line `//!`
summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads.
- `ActivityRunner` is `pub` in its private file, and `mod.rs` re-exports it.
- Each file lists its imports.

The conformance coverage guard reads every file in `runtime/` in place of
the old `include_str!`. The Ledger profile of `SqliteRuntime::prepare`
moves to `docs/ledger/autumn-harvest-sqlite/runtime/open.toml`.
