## Fix — payload codec and erasure gaps of the SQLite parity work (PR #3216, issue #3195)

Four gaps of the "payload store, codec, and erasure" section of issue #3195.
The PR covers part of the issue and does not close it.

- **The inbox of the control database is sealed.** The SQLite plugin wrote
  the payload of a cross-file signal, the body of a front op and the outcome
  of an awaited run to `harvest_fleet_inbox` in clear. The inbox now seals
  each payload field with the codecs of the app, through the same field
  visitor that erasure uses, so each erased field is a sealed field. Search
  attributes stay clear, as in the run row. A row written in clear before
  this change still opens. A front op that does not open answers `500`, and
  a relay op that does not open waits for a driver with the key. Each
  process of the fleet needs the same codec keys. The applied set of the
  Harvest file is sealed too.
- **An upload failure of a local result fails the SQLite run.** The SQLite
  runtime offloads a large local activity result. `codec_failure` did not
  read a payload store upload failure as a codec failure, so the attempt
  stayed open and the local body ran again, inline and on the remote path.
  The run now fails, and the body runs once. A Postgres worker keeps a
  local result inline and never uploads it, so a test pins that instead.
- **A purge keeps the child links of a parent.** A purge removed the
  history of a parent, which was the only durable link to a child on
  another shard after the relay delivered its result. So an erasure of the
  purged parent reported success and did not reach that child. A purge with
  a summary policy now copies those child ids into the new table
  `harvest_summary_child_links`, in the transaction of the delete, and the
  erasure of the summary reads them. Postgres migration
  `20261227235121_harvest_summary_child_links` adds the table with a
  foreign key to `harvest_execution_summaries` (`ON DELETE CASCADE`). The
  SQLite backend adds the same table and a delete trigger on its next open.
  A parent purged before this change has no links: erase a delivered child
  of such a parent by its own id.
- **A legacy child id is not an erasure failure without a pool.** A
  Postgres erasure with no `ShardedDbPool` reported a child whose id has
  random shard bits as an unreached child on another shard. It now reads
  the installed router and pool. A deployment of one shard, or a child id
  that names no readable and no retired shard, was never placed elsewhere,
  so the cascade passes over it.

No new `WorkflowEvent` variant.

Tests: `the_inbox_seals_each_payload_with_the_codecs_of_the_app` and
`a_front_op_seals_its_payload_and_opens_it_again` (plugin);
`an_inline_attempt_whose_upload_fails_never_runs_its_body_again` and
`a_remote_attempt_whose_upload_fails_never_runs_its_body_again` (SQLite),
with the Postgres `a_local_result_skips_the_payload_store`;
`erasing_a_purged_parent_reaches_a_delivered_cross_shard_child` and
`the_summary_gc_removes_the_child_links_of_a_summary` on Postgres, with the
SQLite twins `an_erasure_of_a_purged_parent_reaches_a_delivered_cross_slot_child`
and `the_summary_gc_removes_the_child_links_of_a_summary`;
`erasing_a_parent_without_a_pool_ignores_a_legacy_child_id` (Postgres only:
the SQLite erasure has no pool). Each test fails without its fix.
