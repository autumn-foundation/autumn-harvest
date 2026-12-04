## The builder module splits into files (issue #2878)

`crates/autumn-harvest/src/builder.rs` held 9,649 lines. It is now the
directory `crates/autumn-harvest/src/builder/`. There is one file for each
concern: the default constants, the error type, the accessors of
`BuiltHarvest`, four slices of the `HarvestBuilder` setters, `try_build`,
three groups of build-time checks, `WorkerConfig` and two slices of its
setters. The trailing test module moves verbatim to `builder/tests.rs`.
Each file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- The `HarvestBuilder` and `BuiltHarvest` structs stay in `mod.rs`, so each
  child file reads their private fields.
- A private item that another file uses is `pub(super)`.
- A `pub(crate)` item is `pub` in its private file, and `mod.rs` re-exports
  it as `pub(crate)`.
- Each file lists its imports.

The `HarvestBuilder` rustdoc now sits on the struct. Before, the default
constants sat between the two, so rustdoc showed it on
`DEFAULT_MAX_ACTIVITY_INPUT_BYTES`.

The guards that read the builder as text follow the code. The alert pack
guard reads each file under `builder/`. The concurrency and chain cap guards
exempt `builder/validate_workflows.rs`, which holds the startup checks.
`builder.rs` had no coverage key, so no floor moves.
