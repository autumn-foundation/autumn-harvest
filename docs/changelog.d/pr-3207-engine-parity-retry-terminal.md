## Engine parity: retry, timeout and terminal metrics (issue #3195, part)

- SQLite: a dispatched activity retry takes the seeded jitter of Postgres.
  The seed comes from the run id and the activity id. A positive policy
  delay that jitter cuts below 1 ms waits 1 ms, so the run still blocks on
  its backoff.
- SQLite: a start-to-close overrun retries per the retry policy, as ADR 0005
  says. The last attempt records `ActivityTimedOut { StartToClose }`.
- Postgres: `reset_failed_workflow_task` waits a bounded, jittered backoff:
  100 ms, doubled per claim attempt, capped at 5 s. The timeout reset keeps
  its `scheduled_at`.
- Postgres: a local attempt that fails while a pause lands keeps its
  backoff. The resumed cycle waits the rest of it.
- SQLite: a parent-close cascade records the terminal of each child that it
  closes and reports the unfinished update handlers of the child.
- Postgres: a parent-close cascade on one shard records the terminal of
  each detached child that it closes: `cancelled` for `RequestCancel`,
  `terminated` for `Terminate`. The cross-shard cascade already did. A
  race loser cancel records the terminal of each grandchild that its
  cascade closes, too.
- API change: the deferred handler checks are now
  `execution::DeferredCheck` values, not `(ExecutionId, String)` pairs.
  `check_and_report_unfinished_handlers_batch` takes `&[DeferredCheck]`.
  The `*_collect` start, cancel and terminate functions return them.
  Build one with `DeferredCheck::new` or `From<(ExecutionId, String)>`.
- Both backends: a session task whose input is not a session id records the
  `failed` terminal of the run.

No new `WorkflowEvent` variant and no migration. Tests: SQLite integration
and unit tests, and Postgres DB tests for each item.
