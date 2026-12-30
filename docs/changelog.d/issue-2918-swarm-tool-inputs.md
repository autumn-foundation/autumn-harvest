## Fix — strict `swarm_board` inputs and a recovery hint for a wrong epoch (issue #2918)

Two rough edges of the swarm member tools, from a Snag session.

- **`swarm_board` refuses a malformed field.** It read `after_post: -1` and
  `after_post: "2"` as 0, so a member that passed its cursor as a string read
  every post again on each turn. An unknown `status` gave an empty list. Each
  optional field of the wrong type, a negative number and an unknown `status`
  are now tool errors that name the field, as a malformed `epoch` already was.
  A missing or null field keeps its default, and a `limit` of 0 still counts
  as 1.
- **`stale_epoch` carries a hint.** A renew, a release or a submit at an epoch
  that is not the current one, a future one included, now tells the member to
  read the current epoch with `swarm_board`. The verdict name does not change.
  The docs of `FenceRefusal::StaleEpoch` now say that it covers each epoch that
  is not the current one.

Both changes are in the tool layer, which the in-memory, SQLite and Postgres
stores share. No `WorkflowEvent` variant and no migration. Tests:
`the_board_refuses_a_malformed_field`, `the_board_keeps_each_valid_field` and
`a_wrong_epoch_hint_leads_to_the_current_epoch` in `tests/swarm.rs`.
