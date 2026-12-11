## The context module splits into files (issue #2850)

`crates/autumn-harvest/src/context.rs` held 34,909 lines. It is now the
directory `crates/autumn-harvest/src/context/`. The shared types sit at the
top level. The methods of `WorkflowContext` sit in `context/workflow/`, one
file for each concern: timers, signals, child workflows, fan-out, races,
handlers and so on. The activity side sits in `context/activity/`. The
trailing test module moves verbatim to `context/tests.rs`. Each file starts
with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are impl blocks, visibility and imports:

- The impl block of each context struct splits into one block per file.
- Both context structs stay in `context/mod.rs`. Each file under `context/`
  reads their private fields, so no field changes visibility.
- A private item that another file uses is `pub(super)`, or
  `pub(in crate::context)` when its user is outside the parent directory.
- A `pub(crate)` item that a caller outside the module uses is `pub` in its
  private file, and `mod.rs` re-exports it as `pub(crate)`.
- Each file lists its imports. An import that only a feature or a test uses
  carries that `cfg`.

The guards that read the context as text follow the code. The source scans of
`codec_rotation.rs` and the constructor guard read
`crate::module_source("context")`, each file of the directory joined. The
method census of `autumn-harvest-verify` parses each file under `context/`.
The model file, the docs guards and ADR 0009 name the file that now holds
their line. The Ledger profile moves to
`docs/ledger/autumn-harvest/context/activity/info.toml`.
