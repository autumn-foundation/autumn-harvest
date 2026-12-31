### Added

- A schedule form on the Vantage page of a stored DAG (issue #3290), on
  Postgres and SQLite. It creates a schedule of `harvest_stored_dag@<name>`
  through the create path of `POST /admin/schedules/workflow`, with its
  checks and an audit row with the source `ui`. It needs an admin.
