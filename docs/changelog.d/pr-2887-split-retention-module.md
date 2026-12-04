## The retention module splits into files (issue #2876)

`crates/autumn-harvest/src/retention.rs` held 6,495 lines. It is now the
directory `crates/autumn-harvest/src/retention/`. There is one file for each
concern: the config, the summary policy, the archiver hook, the monitor, the
maintenance passes, the runtime, the scan types, the audit purge, the shard
tick, the candidate delete, the summary reads and GC, the skip predicates and
the legal hold. The trailing test module moves verbatim to
`retention/tests.rs`. The archive fetch tests stay inline in
`retention/archiver.rs`. Each file starts with a one-line `//!` summary.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. The other edits are visibility, imports and paths:

- A private item that another file uses is `pub(super)`. So is a private
  field or method that another file reads.
- `purge_expired_summaries` and `purge_expired_trigger_fires` were
  `pub(crate)`. Only the runtime calls them, so they are now `pub(super)`.
- Each file lists its imports.

The guards that read the retention janitor as text follow the code. The two
source scans of `codec_rotation.rs` read `crate::module_source("retention")`.
The scanner liveness guard names `retention/runtime.rs`. The tenant
isolation guard reads `retention/config.rs`. ADR 0009 names
`retention/candidate.rs`. The Ledger catalog splits into one catalog for
each file under `docs/ledger/autumn-harvest/retention/`.

The module has no coverage floor key, so no floor moves.
