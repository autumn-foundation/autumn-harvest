### Added

- A stored DAG document takes an optional `schedule` (`cron`, `timezone`,
  `input`). When the version becomes active, Harvest sets the schedule of
  `harvest_stored_dag@<name>` through the schedule create path. So
  `harvest dag publish sweep.yaml --activate` alone adds a cron job, on
  Postgres and SQLite. A version without `schedule` keeps the existing
  schedule.
