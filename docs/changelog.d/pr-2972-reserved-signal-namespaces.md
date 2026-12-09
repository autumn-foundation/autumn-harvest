## Agent: reserve the agent answer signal names (issue #2972)

**Behaviour change.** Before this change, any caller that could send an
ordinary signal could also answer an agent wait. A `mutate` token could post
a forged `tool_approval:` `Edit` to the generic signal route and run a
gated tool with arguments of its choice. Now each generic signal ingress
refuses a name under a reserved prefix with `403` and the error code
`reserved_signal_namespace`. A client that answers an approval or an
authorization on a generic ingress moves to the answer route of its kind.
[The upgrade note](../upgrading/agent-answer-routes.md) gives the steps.
Section 1.6 of [`DESIGN-2972.md`](../design/DESIGN-2972.md) holds the design
and an "As built" record.

These clients change:

- `harvest workflow signal` with a reserved name. It now prints the server
  message and the `harvest agents answer` command of the kind, and exits
  with 1 (`CliError::ReservedSignalName`).
- The Vantage signal form. It shows the refusal and names the answer route.
- An MCP Tasks client. A reserved wait is never an elicitation. The task
  reads `working`, with the status text
  `waiting for an agent answer: <name> (answer it on <route>)`.
  `tasks/update` refuses an answer to it with JSON-RPC `-32602`.
- The MCP tool `signal_{wf}`, on both backends.
- An app relay that posts an answer to `POST /workflows/{id}/signal/...`,
  to the by-id signal route or to signal-with-start.

What shipped:

- **Reserved prefixes.** `autumn_harvest_agent::RESERVED_SIGNAL_PREFIXES`
  holds `tool_approval:`, `tool_authorization:`, `tool_reconcile:`,
  `tool_undo:`, `undo_authorization:` and `undo_request:`. The match is
  exact: case-sensitive, colon included, no trim and no case folding. It
  runs on the decoded name, so a percent-encoded name is refused too.
  `reserved_signal_prefix`, `is_reserved_signal_name` and `AnswerKind` are
  new in the agent crate (`reserved.rs`).
- **Generic ingresses refuse a reserved name** before any delivery, keyed
  replay probe, business id lookup or start. On Postgres: the signal route,
  the by-id signal route, signal-with-start (so also the webhook receiver
  and connector dispatch), the batch `Signal` action at submit, the Vantage
  signal form, the MCP tool `signal_{wf}` and MCP Tasks. On SQLite: the
  signal route, the by-id signal route, signal-with-start, the MCP tool and
  MCP Tasks. The `403` body is `{error, error_code, reserved_prefix,
  answer_kind, answer_route}`. Each refusal writes one failed audit row
  under the operation of its ingress, with the `error_summary`
  `reserved_signal_namespace` and the actor.
- **Reserved workflow type.** `RESERVED_WORKFLOW_TYPES` holds
  `agent_compensation`. The design planned it for phase 3, and the fix
  reserves it now. A generic start ingress refuses it with `403` and the
  error code `reserved_workflow_type`. On Postgres: start, signal-with-start,
  update-with-start, `batch_start`, schedule create and update, rerun, fork,
  the DAG trigger and the completion trigger. On SQLite: start,
  signal-with-start, schedule create and the DAG trigger. The MCP tool list
  leaves out each reserved type.
- **Answer routes.** `POST /workflows/{id}/agent-answers/approval/{signal_name}`
  and `.../authorization/{signal_name}`, and the same pair under
  `/workflows/by-id/{workflow_name}/{workflow_id}`, on Postgres and SQLite.
  The kind segment is literal, so a custom role can name one kind. The
  `approval` kind takes `tool_approval:` names and an `Approval`. The
  `authorization` kind takes `tool_authorization:` and `undo_authorization:`
  names and an `AuthorizationAnswer`. A name of another kind gets `400`
  `answer_kind_mismatch`. A payload that does not decode gets `400`
  `undecodable_answer`, and nothing is delivered. The routes are `Mutating`
  and in `ADMIN_SCOPE_ROUTES`, behind `require_admin`. The answer grant is
  the `admin` scope or a custom role that names the route.
- **New audit operation.** `workflow.agent_answer`
  (`OP_WORKFLOW_AGENT_ANSWER`) is in `AUDITED_OPERATIONS`. Each answer
  request writes one row with the actor. The row route holds the decoded
  signal name.
- **Reserved idempotency keys.** An answer route stores a caller key `K` as
  `agent_answer:{len}:{signal_name}:K`, where `len` is the byte length of
  the name. Each generic ingress that takes a key refuses a key under
  `agent_answer:` with `400`, as it refuses `conn:`. So a forger cannot
  claim the key of a real answer first.
- **Clients.** `harvest agents answer <exec> <kind> <signal_name>`, or
  `--by-id <workflow_name> <workflow_id> <kind> <signal_name>`, with
  `--payload-json`, `--payload-file` and `--idempotency-key`. Vantage has an
  "Answer agent wait" form on the workflow detail page, for an admin
  session only (`POST /ui/workflows/{id}/agent-answers/{kind}`).
- **Build check.** A connector binding or a webhook trigger that names a
  reserved signal fails `HarvestPlugin::build`.
- **New xtask audit.** `cargo xtask audit signal-send-sites` runs in the
  `lint` job. Each plugin call of an engine signal-send function must be in
  its allow list, marked `reserved-checked` or `embedder-api`.
- **What stays open.** Engine calls (`signal::send_signal*`,
  `postgres::decide`, `postgres::authorize` and their SQLite twins) and
  workflow calls (`ctx.signal_external_workflow*`) are embedder code. They
  do not check the names. `harvest.entity.op` and `refine_approval:` stay
  on the generic route.
- **No `WorkflowEvent` variant, no migration, no new writer of
  `harvest_events`.** The API contract and the OpenAPI document list the
  four routes and the new `403` and `400` responses.
- **Tests.** `tests/reserved_signal_namespaces.rs` with its answer, route
  walk and Vantage walk modules (Postgres), the `reserved_parity` and
  `auth_parity` modules of `tests/sqlite_plugin.rs`, the MCP tool and Tasks
  suites, `custom_roles.rs`, `connector_integration.rs`, the CLI request
  mapping tests and the `signal-send-sites` self-test.
