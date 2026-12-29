## Fork — an override output meets the cap that the source run recorded (issue #3195)

Part of the "Remote decisions" group of issue #3195. The issue stays open.

`ActivityScheduled` has a new optional field, `result_cap`. The scheduling
process writes the effective result cap of the activity into it: the
declared `max_result_bytes` raised to the global cap. Postgres reads the
registry of the worker that persists the decision. SQLite writes the cap
of the frozen task row. An abandoned dispatch, a reserved session
activity, and an activity that the scheduling process does not know write
no cap.

A fork override output now meets, in order: the cap that the source run
recorded on the `ActivityScheduled` of that occurrence, the registry of the
process that serves the fork, and the global cap. So a fork on a process of
another build checks the cap that the source run used. The shared rule is
`fork_plan::recorded_result_cap`.

No new `WorkflowEvent` variant and no migration. An old event has no
`result_cap` key, reads `None`, and keeps its stored bytes, because a `None`
writes no key. Local activities cannot take a fork override, so
`LocalActivityScheduled` does not change.

Tests: `fork_plan::resolve::tests::the_recorded_cap_follows_the_occurrence`,
`an_old_schedule_event_reads_no_cap`,
`fork::tests::an_override_output_passes_the_recorded_cap_of_the_source`, and
`an_override_reads_the_cap_that_the_source_recorded` on both backends.
