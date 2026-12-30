## SQLite slot fleets — writes and fan-out reads on a standby host (issue #3195)

### Changed

- With `shared_control`, a host that does not hold the control slot now
  sends its writes to the control file through the inbox. The driver of
  the control file applies them. A fan-out read, such as the run list, now
  reads the control file through its driver. Before, each control route of
  such a host answered `503`. Each other read of the control file still
  answers `503` there.
