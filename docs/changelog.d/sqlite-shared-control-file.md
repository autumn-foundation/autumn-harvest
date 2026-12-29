## SQLite slot fleets — one shared control file (issue #3195)

### Added

- **`shared_control` (off by default).** `[harvest.sqlite] shared_control =
  true`, `AUTUMN_HARVEST_SQLITE__SHARED_CONTROL=true` or
  `TenantReplica::share_control(true)` makes the hosts of a slot fleet share
  one control Harvest file. The host of the control slot drives it. The file
  ships to the replica under the epoch of that slot. A host that takes the
  slot restores the file and goes on with its runs. The setting needs slot
  mode, `[database.fleet.ownership]` and a replica (`[replication]` or the
  builder), or the boot stops. A front process cannot share the file yet.
  A host that loses the slot stops the driver of the file and its loops,
  and drives it again when it gets the slot back. The MCP and webhook
  surfaces and the `HarvestSqlite` extractor then read the handle of the new
  driver. Between the two, the extractor answers `503`. Control routes on the
  other hosts answer `503`. With `ship_before_ack`, a control file write
  waits for the replica too. The API tokens, the write audit and the
  sampling policies move to the shared control database.

### Fixed

- **A forwarded write keeps its `Retry-After`.** A write that a front
  forwards through the inbox, and that does not reach the replica of its
  owner, now answers `503` with `Retry-After`, as on the owner.
