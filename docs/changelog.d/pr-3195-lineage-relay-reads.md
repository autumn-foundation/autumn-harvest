## Lineage and relay reads across shards and slot files (issue #3195, part)

Part of the SQLite parity follow-up of issue #3195: the lineage and relay
items of the sharding and engine parity sections.

- Each children page, `?depth` level, tree level and lineage report reads
  the relay rows first and the child runs second, on both backends. The
  relay creates a child before it marks its row, so a child that the relay
  creates between the two reads never goes missing. A `?depth` level now
  probes the held runs of its relay rows, as a page does. A model test in
  `lineage.rs` steps the relay between the two reads at each point.
- A children page reads at most `MAX_PENDING_WINDOWS` (8) windows of relay
  rows from one shard or slot file. A backlog past the cap makes the page
  `partial`, and `unavailable_shards` names the shard with the reason of
  the cap. The cap is a constant, so a later change can move it or replace
  it with a change on the relay side.
- A Postgres children page names a child read error from a shard outside
  the expected set in `unavailable_shards`. Before, the page dropped it.
- The stack, the diagnosis and the UI detail list the children of a run
  from every shard or slot file, with each relay row that waits for its
  start. Before, each read asked the shard or file of the run only.
- The SQLite tree probes the summary rows of retention in every slot file
  and fills `retained_summary_parent_ids`, as Postgres does.
- A SQLite lineage level sends its reads to the slot files of other hosts
  at the same time. A level waits at most one deadline, however many hosts
  are down.
- The SQLite cross-slot relay counts a refused or failed start or settle
  on the row (`attempts`, `last_error`, `last_attempt_at`), so it backs off
  as the Postgres relay does.

No migration and no new `WorkflowEvent` variant. Tests: three new Postgres
tests in `lineage_tree_integration.rs`, four SQLite twins in
`sqlite_plugin_slots/lineage_parity.rs`, one two-down-hosts test in
`sqlite_plugin_fleet_takeover/lineage_reads.rs`, and window cap and race
model unit tests in `lineage.rs`. Each new integration test fails on the
code before this change.
