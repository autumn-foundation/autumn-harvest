## The Vantage dashboard module splits into files (issue #2864)

`crates/autumn-harvest-plugin/src/ui.rs` held 21,016 lines. It is now the
directory `crates/autumn-harvest-plugin/src/ui/`. Each page has a handler
file and a render file: workflows, DAGs, dead letters, workers, schedules,
build routing and gates. The stylesheet sits in `ui/style.rs`. The trailing
test module moves verbatim to `ui/tests.rs`. Each file starts with a
one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and one file move:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads, and a private type that a
  sibling uses through inference.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs` re-exports
  it as `pub(crate)`.
- Each file lists its imports.
- `ui_live.js` moves into `ui/`, so its `include_str!` path is unchanged.

The guards that read the dashboard as text follow the code. The codec writer
guard of the plugin and the retry override guard read each file of `ui/`. The
four Vantage audits of `cargo xtask` join the files of `ui/`, and report each
site by its file and line. The Ledger catalog splits into one catalog for each
file under `docs/ledger/autumn-harvest-plugin/ui/`.
