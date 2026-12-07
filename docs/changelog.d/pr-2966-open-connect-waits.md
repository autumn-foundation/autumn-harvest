## Agent: list the open connect waits (issue #2965)

An app can now find the open connect waits of `autumn-harvest-agent`
itself, for example when a San Mateo connection webhook says that a user
connected an account. Section 5 of `docs/agent-adapter.md` shows the use.

- **By run.** `postgres::pending_authorizations` and
  `sqlite::pending_authorizations` return the open waits of one run as
  `PendingAuthorization` values: the execution id, the signal and the
  notice.
- **By end user.** `postgres::waiting_authorizations` and
  `sqlite::waiting_authorizations` return the open waits of one
  `EndUserId` over every running agent run.
- **Run state.** `postgres::run_state` reports an open connect wait as
  `RunState::WaitingSignal` when the run has no open approval wait.
- **Mark.** A run that parks a call sets the search attribute
  `agent_authorization` (`AUTHORIZATION_ATTR`). The read appends no event,
  so each history replays as before.
