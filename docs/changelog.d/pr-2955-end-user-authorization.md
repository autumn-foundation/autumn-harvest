## Agent: act for an end user, and wait while the user connects an account (issue #2954, PR #2955)

A run of `autumn-harvest-agent` can now act for one end user. A tool can ask
that user to connect an account. The call then waits durably and runs again
after the user connects. [ADR 0022](../adr/0022-end-user-authorization.md)
gives the decision. Section 5 of `docs/agent-adapter.md` shows the use.

- **Principal.** `AgentTask::principal`, `ToolCallRequest::principal` and
  `ToolContext::principal` name the end user (`Principal`, `EndUserId`). A
  delegated child keeps it. A durable agent takes it from
  `UserMessage::principal`, set with `AgentOp::acting_for`. A heartbeat, a
  follow-up and a peer message act for nobody. A steer of another end user
  never joins a running op: `Steer::principal` carries the user, and the op
  runs on its own.
- **Ask.** A tool returns `AgentError::authorization_required` with an
  `AuthorizationRequest`: the integration, the connect page of the app and a
  reason. `ErrorKind::AuthorizationRequired` is new. The harness checks the
  request and puts it on `ToolOutcome::authorization`.
- **Wait.** The loop sends one notice, the new activity
  `agent_authorization_notice` (`Delivery::notify_authorization`). It waits
  on `tool_authorization:<round>:<position>:<wait>:<call_id>` until an
  `AuthorizationAnswer`, an interrupt or `authorization_timeout_secs`
  (default one hour, also on `AgentProfile`). `sqlite::authorize` and
  `postgres::authorize` send the answer.
- **Resume.** Only `connected` runs the call again, with the same
  idempotency key. `ToolContext::authorization_waits` counts the waits. A
  call waits at most `MAX_AUTHORIZATION_WAITS` (3) times. A probe and an
  unattended run never park. Each refusal gives the model the link.
- **Replay.** The patch `agent_tool_authorization` gates the wait. A
  history from before it replays a call that asks as a plain error. The
  default timeout and a missing principal are not serialized, so a child
  run of an old history starts with its recorded input. No `WorkflowEvent`
  variant and no migration.
- **Proof.** `formal/verus/src/agent_authorization.rs` mirrors `ask_step` and
  `resume_step`. It proves that a call runs at most
  `MAX_AUTHORIZATION_WAITS` + 1 times, that only a `Connected` end runs it
  again, and that a run that cannot wait never parks. 469 items verify.
- **Tests.** `tests/tool_authorization.rs` (11 tests, SQLite), plus `a_steer_of_another_end_user_runs_as_its_own_op`: connect and
  resume with the same key, decline, unreadable answer, deadline, the bound,
  an unattended run, a bad link, a durable agent op, a durable resume, an
  interrupt, and a strict replay of each history.
- **Breaking for struct literals.** `ToolCallRequest`, `ToolOutcome`,
  `AgentTask`, `UserMessage` and `AgentProfile` have new public fields. The
  constructors set them.
