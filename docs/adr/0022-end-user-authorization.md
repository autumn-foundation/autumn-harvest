# ADR 0022: A tool call can wait for the end user to connect an account

## Status

Accepted.

Amended by issue #2972: only the `authorization` answer route of the
management API delivers an answer. See
[the amendment](#amendment-the-answer-route-issue-2972).

## Context

- An agent often acts for one end user. A tool that calls a third-party
  API, such as GitHub, needs the credential of that user. San Mateo gives
  the app a grant per end user (San Mateo ADR 0014).
- Before issue #2954, `ToolContext` did not name the end user. A tool read
  it from the session id or from a global.
- The user may not have connected the account yet. The tool could only
  fail, and the model told the user to connect the account and ask again.
  The run lost its place.
- A gated call already parks on a durable signal with a deadline (section 5
  of `docs/agent-adapter.md`). An unconnected account needs the same wait.
- San Mateo ADR 0016 puts the connect page in the app. The page signs the
  user in and checks that the user is the end user of the grant. The link
  holds no token.

## Decision

1. **A run carries a principal.** `AgentTask::principal` names the end user.
   The tool-call request carries it, and `ToolContext::principal` shows it
   to each call. A delegated child keeps the principal of its parent. A
   durable agent takes it from `UserMessage::principal` of the op. A
   heartbeat, a follow-up and a peer message act for nobody. The model
   never sets it. A steer joins a running op only when both act for the
   same end user. Any other steer runs as its own op, so the text of one
   user never runs under the credentials of another.
2. **A tool asks with an error.** A tool returns
   `AgentError::authorization_required(AuthorizationRequest)`. The request
   names the integration, the connect page of the app and a reason. The
   harness checks the request: an integration of 1 to 128 bytes, and an
   `http` or `https` link of at most 2048 bytes. A request that fails the
   check is a plain tool error.
3. **The loop parks the call.** The call sends one `AuthorizationNotice`
   through `Delivery::notify_authorization`. It then waits on the signal
   `tool_authorization:<round>:<position>:<wait>:<call_id>`. A durable
   agent also races an interrupt. A deadline,
   `AgentTask::authorization_timeout_secs`, ends the wait. The default is
   one hour.
4. **Only `connected` runs the call again.** The answer
   `AuthorizationAnswer::Connected` runs the same call with the same
   idempotency key. `ToolContext::authorization_waits` counts the waits. A
   decline, an unreadable answer, a deadline and an interrupt refuse the
   call. The model reads the link and the reason.
5. **The waits are bounded.** A call waits at most
   `MAX_AUTHORIZATION_WAITS` (3) times. The next ask refuses the call.
6. **A run that nobody watches never parks.** A probe and an unattended run
   refuse the call at once. The model reads the link, so the report of the
   run can name it.
7. **The new fields keep old inputs.** A default timeout and a missing
   principal are not serialized. A child run of a history from before this
   change starts with the input that the history recorded.
8. **A patch gates the wait.** A history from before the gate read a call
   that asks as a plain error. The patch `agent_tool_authorization` keeps
   that branch on replay.

`ask_step` and `resume_step` in `authorization.rs` are the kernel.
`formal/verus/src/agent_authorization.rs` proves three properties for every
input. A call runs at most `MAX_AUTHORIZATION_WAITS` + 1 times. Only a
`Connected` end runs a call again. A run that cannot wait never parks a
call.

## Consequences

- The resume never skips the check of the tool. The tool runs again and
  reads the credential again. A false `connected` answer therefore costs one
  more ask, never a call without a credential.
- Whoever can send a signal to the run can end a wait. Guard the signal
  path as you guard the approval path. The worst case is the bound of
  waits, then a refusal. The amendment below narrows this path on the
  management API.
- Each wait has its own signal name. A late answer to one wait never ends
  the next wait of the same call.
- The request goes into workflow history. It must hold no secret. The
  connect link names the integration and the grant, and holds no token.
- `ToolCallRequest`, `ToolOutcome`, `AgentTask`, `UserMessage` and
  `AgentProfile` have new public fields. A struct literal of one of them
  must add the fields. `ToolContext::new` and `AgentTask::new` set them.
- The notice carries each field that an answer needs. The agent status of
  a durable agent is `waiting_authorization` during a wait.
- Issue #2965 adds the list of open waits, by run and by end user, on both
  backends. It reads the history, so it adds no event. A run that parks
  sets the search attribute `agent_authorization` with its notice, so the
  cross-run read lists only those runs. The attribute stays set, because
  the history decides which waits are open.

## Amendment: the answer route (issue #2972)

### Context

- The decision above sent the answer as an ordinary signal. Any caller
  that could send a signal could therefore send `Connected` or `Declined`.
  A forged `Declined` refused the call. A forged `Connected` cost one more
  ask.
- An approval had the same gap, and there a forged `Edit` ran a gated tool
  with arguments of the caller's choice.
  [`DESIGN-2972.md`](../design/DESIGN-2972.md#16-reserved-signal-namespaces)
  section 1.6 holds the fix.

### Decision

- `tool_authorization:` and `undo_authorization:` are reserved signal
  prefixes, in `autumn_harvest_agent::RESERVED_SIGNAL_PREFIXES`.
- Each generic signal ingress of the management API refuses a name under
  them with `403` and the error code `reserved_signal_namespace`. MCP Tasks
  shows such a wait as text, never as an elicitation.
- The management API delivers the answer only through
  `POST /workflows/{id}/agent-answers/authorization/{signal_name}` and its
  by-id form. The route decodes the payload as an `AuthorizationAnswer`.
  It needs the answer grant: the `admin` scope, or a custom role that names
  the route.
- A connect relay then holds the `authorization` routes only. It cannot
  send an approval.
- `postgres::authorize` and `sqlite::authorize` do not change. They are app
  code, and the app owns their trust.

### Consequences

- A connect page that posted the answer to the generic signal route must
  move to the answer route. A relay that uses an API token needs an `admin`
  token, because a token has no role.
  [The upgrade note](../upgrading/agent-answer-routes.md) gives the steps
  and the role `agent-connect-relay`.
- Each answer writes one `workflow.agent_answer` audit row with the actor.
  Each refused forge writes one failed row under the operation of its
  ingress.
