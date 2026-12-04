## The Firecracker launcher splits into files (issue #2899)

`crates/autumn-harvest/src/sandbox/firecracker/launcher.rs` held 5,770
lines. It is now the directory `launcher/`. There is one file for each
concern: the launcher start, the configuration checks, the tenancy and
lease, the image pin, the version check, the sweep, the launch, golden
snapshots and the running microVM. The trailing test module moves verbatim
to `launcher/tests.rs`. Each file starts with a `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads.
- `mod.rs` re-exports each public item, so every public path stays the same.
- The one `impl FirecrackerLauncher` block splits into one block per file.
- Each file lists its imports.

The isolation gate scans `src/sandbox` recursively, so it reads the moved
tests. The module has no coverage key, so no floor moves.
