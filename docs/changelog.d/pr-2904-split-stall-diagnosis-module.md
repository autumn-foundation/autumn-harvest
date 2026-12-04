## The stall diagnosis module splits into files (issue #2902)

`crates/autumn-harvest/src/stall_diagnosis.rs` held 5,878 lines. It is now
the directory `crates/autumn-harvest/src/stall_diagnosis/`. There is one file
for each concern: the health verdict, the `BlockedOn` verdict, the fact
snapshots, the pending activity classifier, the workflow task checks, the
execution classifier and the summary. The trailing test module moves verbatim
to `stall_diagnosis/tests.rs`. Each file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and doc links:

- A private item that another file or the test module uses is `pub(super)`.
- Each file lists its imports.
- An intra-doc link to an item in a sibling file names its path.

No guard reads the module as text. The module has no coverage floor key, so
no floor moves.
