## SQLite fleet: schedule bulk actions, history export deadlines and job status across hosts (issue #3221, part of #2019)

- The Vantage "Pause all matching" and "Resume all matching" actions read
  each file as the schedule list does. A slot of another host answers
  through its owner, and its owner applies each pause or resume. Before,
  the action read local files only, so it left the remote schedules that
  the page counted unchanged. A DAG schedule now pauses too: the action
  writes the stored name, not the cleared page column.
- The batch and sample history exports share one `OwnerWatch` across their
  reads. The first timeout of a host fails its other slots at once, and
  the first forward pings the other owner hosts. An export over many slots
  of a down host waits about one deadline, not one for each slot.
- A slot-mode batch job records the slots that must take it. The control
  file's `harvest_batch_jobs` row gets a new nullable column
  `awaiting_shards` (a JSON array; `migrate` adds it to an older file). The
  submission stores each enrolled slot, and the control file removes each
  slot that took the job. `GET /batch-operations/{id}` and the list treat a
  waiting slot as a file that has not begun, so a slot that missed the job
  never lets it read `Completed` or `Failed`. A retry with the same key
  repairs the slot and clears it. No Postgres change: a Postgres job is one
  row.

Tests: `a_schedule_bulk_action_of_one_host_changes_a_schedule_of_another`
and `a_history_export_over_a_down_host_waits_one_deadline`
(`sqlite_plugin_fleet_takeover`), `a_batch_job_with_a_missed_slot_never_reads_as_completed`
and `a_batch_job_that_reached_each_slot_waits_for_none`
(`sqlite_plugin_slots`), the awaited-slot tests in the SQLite crate's
`batch_jobs` suite, and `migrate_adds_the_batch_awaiting_shards_column`.
