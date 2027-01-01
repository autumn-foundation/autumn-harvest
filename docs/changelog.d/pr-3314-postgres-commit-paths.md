### Fixed

- Race-loser metrics wait for the outer commit (issue #3228).
  `apply_race_loser_cancellations` no longer records them. It returns them
  in `RaceLoserCancellations::after_commit`, with the completion-trigger
  starts of the cancelled children. A savepoint inside the persist
  transaction of a workflow task puts that work in a scope, and the task
  runs it after its commit. A rollback drops it. So a retry that cancels
  the same losers again counts each loser once. The hidden function
  now returns `RaceLoserCancellations`, not a
  tuple.
- A Postgres local body runs once when another process claims the task
  after a failed commit (issue #2019). A result that outlasts the commit
  retries goes to the new table `harvest_kept_local_results`. The next
  claim of the task, in any process, appends it and runs no body. The keep
  writes the write ledger entries of the body in the same transaction. The
  append deletes the row, and PII erasure and retention delete the rows of
  the run. Codec rotation converts the `output` column. Migration
  `20270101195440_harvest_kept_local_results`.
