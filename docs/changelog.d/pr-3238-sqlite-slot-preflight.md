## SQLite slot mode: the preflight reads each slot file (issue #3195)

Part of the SQLite parity follow-ups of issue #2949. This entry does not
close issue #3195.

- `GET /admin/preflight` in slot mode runs its file checks (`migrations`,
  `shard_availability`, `writer_lock`, `schedule_resolvability`,
  `dlq_read_access`) on the control file and on each slot file of the
  host, as a Postgres preflight runs them on each shard. Each merged check
  takes the worst status, names each failed shard in `affected_shards`,
  and lists every shard row in its `shards` detail.
- A slot of another host is a `warn` in `shard_availability`. The
  preflight of its owner checks it. A slot with no file has no check.
- Tests: `preflight_checks_each_slot_file`,
  `preflight_names_a_broken_slot_file` and
  `preflight_skips_the_slots_of_another_host_with_a_warning`.
