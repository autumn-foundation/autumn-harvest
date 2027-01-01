## SQLite eligibility facts and connector restarts (issues #3223, #3241)

- The SQLite queue and task eligibility routes read `every_queue` and the
  handler set of each worker registry row. A driver that claims each queue
  serves a queue that its row does not list. A row with a handler set
  reports the new reason code `handler_not_registered` for a task whose
  activity type it does not register. A row of an older build has no
  handler set and counts for each type. Postgres stores neither fact, so
  its answers do not change.
- With `shared_control` and the `connectors` feature, a host that gets the
  control slot back starts its broker consumers again. Before, they came
  back only after a process restart. A positional source (Kafka) rebuilds
  its consumer from the last commit before its new loop starts, so the
  restart skips no message that the old loop did not settle.
- Tests: `a_host_that_gets_the_control_slot_back_restarts_its_connectors`,
  `a_takeback_rebuilds_a_positional_source_first`,
  `a_driver_that_claims_each_queue_serves_an_unlisted_queue`,
  `a_process_without_the_handler_of_the_task_is_not_eligible`.
