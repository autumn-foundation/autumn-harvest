## SQLite slot fleets — writes across hosts and a lossless takeover option (issue #3195)

Four "Several hosts" gaps of the SQLite slot fleet close. Postgres had
each of these already.

- **An HTTP start for a slot of another host reaches its owner.** The start
  routes, the DAG trigger and the start of a keyed signal-with-start file now
  forward through the control inbox, as a webhook, a connector or an MCP
  start does. They no longer answer `421`. A retry with the same
  idempotency key starts no second run. A DAG patch for a home slot of
  another host still answers `421`, because its answer reads that file.
- **`ship_before_ack` (off by default).** `[harvest.sqlite]
  ship_before_ack = true`, `AUTUMN_HARVEST_SQLITE__SHIP_BEFORE_ACK=true` or
  `TenantReplica::ship_before_ack(true)` makes each write of a slot or
  tenant file answer only after the replica holds it. A takeover then loses
  no acknowledged write. A write that does not ship answers `503` with
  `Retry-After` (`HarvestSqliteError::NotDurable`). The default keeps the
  `rpo_secs` window.
- **Run-default and activity overrides live on the control database.**
  With ownership on, every host reads and writes the same override rows, so
  a start on any host takes the same defaults and a recompute on any host
  checks the same override. The first host that boots copies the overrides
  of its control file.
- **A completion trigger reaches the control file of each host.** With
  ownership on, a create also writes `harvest_fleet_completion_triggers` on
  the control database. Each host copies new rows into its own control file
  at each tick. A refused write restores each file and fails the create.
  A file whose write committed but did not reach the replica is restored
  too.

- **A control file write stays on its volume.** Every host drained the
  inbox rows of the key `control`. So with two hosts on one control
  database, a host could apply a write of a front of another volume to
  its own control file. Each volume now writes its own key to
  `<control file>.inbox-key`, and a host drains only that key and the
  older shared key. The key file sits at the canonical path of the control
  file, so a symlink of the file shares its key. Upgrade the driver process of a volume before its
  fronts.

The control Harvest file still has no takeover across hosts.

No migration of a Harvest file. The control database gains two override
tables and `harvest_fleet_completion_triggers`, created at boot. No new
`WorkflowEvent` variant.

Tests: `sqlite_plugin_slots` (`a_start_for_a_slot_of_another_host_goes_to_its_owner`,
`a_slot_that_another_host_owns_answers_421`,
`harvest_slots_spread_over_two_ownership_ranges`), `sqlite_plugin_fleet_takeover`
(`a_takeover_keeps_each_write_that_shipped_before_its_ack`,
`without_ship_before_ack_a_takeover_loses_an_unshipped_start`,
`host_writes::a_run_defaults_change_on_one_host_applies_on_another`,
`host_writes::a_recompute_on_another_host_reads_the_shared_override`,
`host_writes::a_completion_trigger_of_one_host_reaches_another`,
`a_trigger_that_does_not_reach_the_replica_leaves_no_row`), the config
unit test `sqlite_ship_before_ack_is_off_by_default_and_set_by_file_or_env`
`completion_trigger::tests::the_fleet_triggers_list_each_write_after_a_read`,
`sqlite_plugin_processes::a_front_control_write_stays_on_its_volume` and
`front::tests::each_volume_has_its_own_control_key`.
Each new test failed before its fix.
