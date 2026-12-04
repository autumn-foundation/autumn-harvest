## The CLI crate root splits into files (issue #2882)

`crates/autumn-harvest-cli/src/lib.rs` held 20,979 lines. It now holds the
crate doc, the constants, the module declarations and the re-exports. The
rest moves to 26 flat files beside it: the clap argument trees, the error
type, `run_cli`, one file for each database-direct command, the HTTP
transport, the table renderers and the request builders. The 24 test
modules move verbatim to `tests.rs` and keep their names. Each new file
starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. Every public path of `autumn_harvest_cli` stays the same.
The other edits are visibility and imports:

- A private item that another file uses is `pub` in its private file. So
  is a private type that a sibling uses through inference. The files are
  private modules of the crate root, so nothing outside the crate sees them.
- A private field or method of a public type that another file uses is
  `pub(crate)`, so the public API does not grow.
- A `pub(crate)` item is `pub` in its private file, and the crate root
  imports it.
- Each file lists its imports.

The guards that read the file as text follow the code. The
`libpq-keyword-sync` audit of `cargo xtask` reads `is_connection_keyword`
from `migrate.rs`. The Ledger catalog of the two `dr` queries is now
`docs/ledger/autumn-harvest-cli/dr.toml`.
