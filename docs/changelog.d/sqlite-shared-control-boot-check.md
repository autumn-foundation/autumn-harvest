## SQLite slot fleets — boot check and rollout guide for the shared control file (issue #3195)

### Changed

- With `shared_control`, the boot of a host that cannot hold the control
  slot now stops while its own control file holds a run that is not
  terminal. That host never drives a control file again, so the run would
  stop for good. The error names the file and some of the runs. The guide
  gives the steps to turn the setting on in a fleet that runs.
- The check skips a control file that was the shared control file, because
  the replica holds its runs. A file that a host drove with the setting off
  after that counts again: the new runs are in no replica. The SQLite crate
  adds `fleet_epoch::opened_unfenced` and
  `SqliteRuntime::mark_unfenced_open` for this mark.
