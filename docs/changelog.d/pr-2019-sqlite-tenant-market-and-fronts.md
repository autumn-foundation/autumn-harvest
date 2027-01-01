## SQLite parity: a task market for tenant files, and a front on a shared control file (issue #2019)

Part of epic #2019. It closes the last per-tenant and front gaps of
`docs/sqlite-backend.md` §12.

- **Tenant files have a task market.** A per-tenant deployment builds the
  task market on its control database, with the queue rule of a single
  file. With no `[harvest.worker] queues` and no role pin, the driver of a
  tenant file serves each queue. With a list, it hands each task and
  decision of another queue to the market, and a standby process claims
  them. The remote body runs in the tenant scope of its run. The relay of a
  tenant file holds the market only, because a tenant file resolves each
  external request in its own file.
- **A per-tenant front always has a control database.** autumn-web refuses
  `[database.fleet]` without a file-backed SQLite `database.url`, so the
  gap "a per-tenant front needs a control database" could not occur. The
  dead boot refusal is gone, and the docs say why.
- **A front can share the control file.** `shared_control` no longer
  refuses `harvest.worker_enabled = false`. A front sends each control
  write through the inbox key `control` to the host of the control slot.
  It reads a follower copy of the control file, which its own replica
  reader restores at each tick. That reader runs no ship loop. A front
  never takes the control slot, so its boot applies the check of a host
  that cannot hold it: its own control file must hold no open run. The
  `HarvestSqlite` extractor of a front gives its front handle.
- **Tests.** `tests/sqlite_plugin_processes.rs` runs a driver, a standby
  and a front on per-tenant files: the front starts and signals runs of a
  tenant, and the standby runs the activity of the queue that the driver
  does not serve, in the tenant scope. `tests/sqlite_plugin_fleet_takeover.rs`
  runs a front process beside the host of the control slot: the front
  reads a run of the shared control file from its follower copy, and its
  signal completes the run.
