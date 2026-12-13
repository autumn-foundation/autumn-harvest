## Agent: connect waits of a compensation (issue #3050)

Part of epic #2972, phase 3 ("compensation"). An inverse can need the end
user to connect an account. Record section 5.4 of
`docs/design/DESIGN-2972-3-compensation.md` holds the rules ("As built
(#3050)").

- The inverse runs under the recorded principal of the forward call. The
  input of `agent_tool_compensate` holds refs only and refuses an unknown
  field, so a client cannot choose the principal or the signal.
- A live run that can wait, and a post-terminal undo that a person asked
  for, park on `undo_authorization:{exec}:{step}:{call_id}:{wait}`. The
  harness sends one `AuthorizationNotice` to the end user of the forward
  call, for the run that waits. The `authorization` answer route resumes
  the wait. `Connected` runs the inverse again on a new activity.
- A probe, an unattended run and an `undo_tree` call with no
  `requested_by` record `NeedsAuthorization`, log it at `warn` and leave the
  token open. So does any other end of a wait. No route is new.
- New public items of `autumn-harvest-agent`: `reversibility::UndoPark`,
  `reversibility::undo_authorization_name`,
  `CompensateRequest::park` with `CompensateRequest::with_park`,
  `Compensated::parked` (a field and a constructor) and
  `CompensationInput::attended`. Each new field takes a serde default and
  writes no bytes when empty.
- The connect wait of a forward call now waits through the shared
  `await_answer`. Its recorded commands do not change.

No migration, no new `WorkflowEvent` variant, no new SQL and no new patch.
A run with no opt-in records nothing new. An opted-in run records the new
`park` field only on an attended compensate, behind the
`agent_reversibility_compensation` patch. The compensation history holds no
request and no end user.

Tests: `reversibility/authorization_tests.rs` runs the workflow waits on
SQLite. A live undo waits and restores after `Connected`, and a declined
wait records `NeedsAuthorization`. A probe end records it with no notice. A
post-terminal undo with an actor waits, and one with no actor leaves the
token open for a later request. Each run replays strictly.
`tests/agent_reversibility.rs` mod `undo_authorization` runs the activity
against a real forward call of an app tool, and refuses a request that
names a principal. `tests/sqlite_plugin/reserved_parity.rs` proves that a
forged `Connected` gets `403` and that the `authorization` route resumes a
parked run.
