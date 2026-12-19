## Fix — an erasure tombstones the input of every dead letter of the run (PR #3151)

A dead letter copies the input of the task that failed for good. A history
cap writes one with the run input on both backends. The SQLite erasure
scrubbed no dead letter. The Postgres erasure scrubbed only `CALLBACK` rows
(issue #605). So `erase_workflow_payloads` reported success while the run
input stayed readable through the DLQ routes.

Both backends now tombstone the `input` of each dead letter of the erased
run and of each erased child, of every task type. The error, the attempts,
the type and the triage tags stay. `EraseOutcome::dead_letters_scrubbed`
counts every dead letter of the run, not only `CALLBACK` rows. A redrive
already refuses a run with an erased input, so a scrubbed row never runs
again. No migration and no new `WorkflowEvent` variant.

Tests: `erase_tombstones_every_dead_letter_of_the_run` and
`erase_tombstones_the_dead_letters_of_an_erased_child` on Postgres, with the
SQLite twins `an_erasure_tombstones_the_input_of_a_history_cap_dead_letter`
and `an_erasure_tombstones_the_dead_letters_of_an_erased_child`.
