### Added

- The `stored-dag-sweep` example: a deploy that takes new cron jobs with no
  build. It registers the built-in `harvest_sql` step and one database. Its
  acceptance test starts the binary once, adds one sweep job through the
  `harvest` CLI and one through the Vantage forms, and checks that each job
  deletes its old rows while the process keeps running.
