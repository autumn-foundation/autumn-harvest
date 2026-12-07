## The partition module splits into files (issue #2877)

`crates/autumn-harvest/src/partition.rs` held 7,749 lines. It is now the
directory `crates/autumn-harvest/src/partition/`. There is one file for each
concern: the constants, the cohort algebra, the options and reports, the
catalog, partition creation, the refusal checks, enable, disable, the
sweeper, partition drops, the `DEFAULT` drain, maintenance and the migration
plan. The module doc, with the `cohort` key argument, stays in
`partition/mod.rs`. The trailing test module moves verbatim to
`partition/tests.rs`. Each file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. Every public path under `autumn_harvest::partition` stays
the same. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs` re-exports
  it as `pub(crate)`.
- Each file lists its imports. An import that only the `db` feature needs
  carries that `cfg`. `sweep.rs`, `reclaim.rs` and `drain.rs` hold only
  `db` items, so `mod.rs` gates each of them whole.
- An intra-doc link to an item in a sibling file gets an explicit target,
  such as `(super::enable_partitioning)`. The link text does not change.

The Ledger catalog splits into one catalog for each file under
`docs/ledger/autumn-harvest/partition/`. ADR 0009, `CLAUDE.md`, the
comment-hygiene docs and three source comments name the new files.

The coverage baseline has no key for this module, so no floor moves.
