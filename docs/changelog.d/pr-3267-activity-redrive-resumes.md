## Engine — an activity dead-letter redrive resumes its run (issue #3095)

The quarantine of an activity fails the run and closes each open task row of
it. A redrive reopened the run and enqueued the activity again, but it left the
workflow task and the sibling activities closed. The activity then completed,
no wake found a workflow task, and the run stayed `RUNNING` for ever.

`redrive_dead_letter` now opens the closed rows that the history still waits
for, in the transaction of the redrive. These are the workflow task and each
pending sibling activity. A settled activity does not run again. The rows get
the slot of the redriven task, so the bulk path `redrive_dead_letters` and its
spread work the same way. The total deadline of a sibling moves by the time
that the run was closed. When two pending activities have one name, the
redriven row keeps its activity id and carries its earlier starts. The hygiene
sweep keeps a `FAILED` activity row while its run has a dead letter.

SQLite had the same defect and gets the same fix. Its seal deleted the pending
tasks and the timers of the run, and its redrive never enqueued the activity.
The seal now keeps these rows closed when the run has a dead letter, and the
redrive opens them. The seal also keeps the signals that the run did not read yet. Both backends pick the rows with
`dlq_model::redrive_plan`.

Replay hid the markers and timers just before a superseded failure, because a
failing decision cycle writes them. An activity quarantine has no such cycle,
so a redriven run lost a timer that it still waited for. `WorkflowRedriven`
gets the optional field `activity_quarantine`, and replay then keeps these
records. A stored event has no such field and replays as before. Code that
builds a `WorkflowRedriven` value must set the new field.

No new `WorkflowEvent` variant and no migration. `WorkflowRedriven` stays the
only event of a redrive. A run that an older release already redrove and
stalled is not repaired. Tests: `redrive_activity_resume_db_tests` on Postgres,
and `redrive_activity_resume` on SQLite.
