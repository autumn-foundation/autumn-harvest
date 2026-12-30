## SQLite slot fleets — follower copy of the shared control file (issue #3195)

### Changed

- With `shared_control`, a host that does not hold the control slot now
  serves each read of the control file, such as the describe of one run.
  It reads a follower copy that it restores from the replica at each tick.
  Such a read can lag the driver by `rpo_secs` plus one tick. Before, these
  reads answered `503` on that host.
