## The backup verifier splits into files (issue #2896)

`crates/autumn-harvest/src/backup_verify.rs` held 5,363 lines. It is now the
directory `crates/autumn-harvest/src/backup_verify/`. The pure half has one
file for each concern: the finding vocabulary, the reports, the DSN guard,
the run options and the completion-trigger fire routing. The db half,
`probes`, is its own directory: the shard probe pass, the reference scan, the
trigger fire scan, the replay sample, the reference adjudication and the
trigger fire adjudication. The trailing test module moves verbatim to
`backup_verify/tests.rs`. Each file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
public signature changes. Every public path under `autumn_harvest::backup_verify`
stays the same. The other edits are visibility, imports, paths and doc links:

- A private item that another file uses is `pub(super)`. So is a private
  field that another file reads.
- `is_await_transport_failure` is `pub(in crate::backup_verify)`, because the
  unit tests read it through `probes`.
- `options` and `trigger_routing` hold only `db` and `testing` items, so the
  module declaration carries that `cfg` once.
- `verify_shard` loses its `#[allow(clippy::too_many_lines)]`. Five helpers
  take its probe list, its layout-dependent probes, its probe loop, its
  population reads and its fire collection. The query order and the
  soft-error order stay the same.
- Each file lists its imports. Doc links that lost their import name their
  target.

The Ledger catalog splits into one catalog for each file under
`docs/ledger/autumn-harvest/backup_verify/probes/`. The comments that cite
`parse_dsn_identity` name `backup_verify/dsn.rs`.

The module has no coverage floor key, so no floor moves.
