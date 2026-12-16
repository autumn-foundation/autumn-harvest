# Upgrading: agent answers move to their own routes

A person answers an agent wait with a signal under a reserved name, such as
`tool_approval:0:1:write_1`. Before issue #2972, any caller that could send
an ordinary signal could also send such an answer. A `mutate` token could
post a forged `Edit` and run a gated tool with arguments of its choice.

Now only the answer routes of the management API deliver an answer, under
the answer grant. Section 1.6 of
[`DESIGN-2972.md`](../design/DESIGN-2972.md#16-reserved-signal-namespaces)
holds the design.

The change needs no migration, adds no `WorkflowEvent` variant and changes
no stored data. A run that waits on an answer keeps waiting across the
upgrade. Send its answer to the new route after the upgrade.

---

## 1. Reserved signal names — BEHAVIOR CHANGE

**What changed.** Seven prefixes are reserved. Issue #3005 adds the
seventh, `tool_demotion:`. Issue #3029 adds the `reconcile` route for
`tool_reconcile:`, and issue #3045 adds the `undo` route for
`tool_undo:`. The match is exact: it is
case-sensitive, it includes the colon, and it does not trim the name.

| Prefix | Answer kind | Answer route accepts it |
|---|---|---|
| `tool_approval:` | `approval` | yes |
| `tool_authorization:` | `authorization` | yes |
| `undo_authorization:` | `authorization` | yes |
| `tool_reconcile:` | `reconcile` | yes |
| `tool_undo:` | `undo` | yes |
| `undo_request:` | none | no |
| `tool_demotion:` | `demotion` | yes |

No answer route accepts `undo_request:`. Issue #3049 adds
`POST /workflows/{id}/agent-compensation`, which sends it to the
compensation run of a run tree under the same grant.

`autumn_harvest_agent::RESERVED_SIGNAL_PREFIXES` holds the list. Each
generic signal ingress refuses a name under one of them with `403`:

```json
{
  "error": "signal names under the reserved prefix 'tool_approval:' answer an agent wait, so a generic signal route never delivers one; send the answer to POST /workflows/{id}/agent-answers/approval/{signal_name} with the answer grant",
  "error_code": "reserved_signal_namespace",
  "reserved_prefix": "tool_approval:",
  "answer_kind": "approval",
  "answer_route": "POST /workflows/{id}/agent-answers/approval/{signal_name}"
}
```

The generic ingresses are:

- `POST /workflows/{id}/signal/{signal_name}` and the by-id signal route;
- `POST /workflows/{workflow_name}/signal-with-start`, which the webhook
  receiver and connector dispatch also call;
- `POST /batch-operations` with a `Signal` action, at submit;
- the Vantage signal form;
- the MCP tool `signal_{wf}` and MCP Tasks;
- the same routes of the SQLite API.

Each refusal writes one failed audit row under the operation of its
ingress, with the `error_summary` `reserved_signal_namespace` and the actor.
So you can find each attempt in the audit trail.

**Who is affected.** A client that sends an approval or an authorization
answer through a generic ingress:

- `harvest workflow signal <exec> tool_approval:...`;
- an operator who answers on the Vantage signal form;
- an MCP Tasks client that answered an approval as an elicitation;
- an MCP client that calls `signal_{wf}` with a reserved name;
- an app relay that posts an answer to the generic signal route, such as a
  chat bot that relays "Approve".

A connector binding or a webhook trigger that names a reserved signal now
fails `HarvestPlugin::build` with a panic that names the binding.

**What to do.** Move each client to the answer route of its kind
(section 2). Give each one the answer grant (section 3). Rename a binding
signal that uses a reserved prefix.

These stay open, because they are embedder code:

- the in-process calls `postgres::decide`, `postgres::authorize`,
  `sqlite::decide` and `sqlite::authorize` of the agent crate;
- engine calls such as `signal::send_signal`, and the workflow call
  `ctx.signal_external_workflow`.

An app that answers through them changes nothing.

## 2. The answer routes — NEW

Each kind has two routes. The kind is a literal path segment.

| Kind | Routes | Payload |
|---|---|---|
| `approval` | `POST /workflows/{id}/agent-answers/approval/{signal_name}`, `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}` | `Approval`, such as `{"verdict":"approve"}` |
| `authorization` | `POST /workflows/{id}/agent-answers/authorization/{signal_name}`, `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}` | `AuthorizationAnswer`, such as `{"outcome":"connected"}` |

- A name of another kind, or an unreserved name, gets `400` with the error
  code `answer_kind_mismatch`.
- A payload that does not decode as the type of the kind gets `400` with
  `undecodable_answer`. Nothing is delivered.
- A delivery answers `202`, as the generic signal route does. The by-id
  form also carries the resolved `execution_id`.
- The route delivers the decoded answer. An unknown field is dropped, and
  a default is filled in.
- Each request that reaches the route handler writes one
  `workflow.agent_answer` audit row with the actor. That includes a
  refusal of the handler and a failed delivery, such as a payload over the
  signal cap. The route of the row holds the decoded signal name. The key
  of the row is the caller key, not the stored key.
- The scope layer or the role layer refuses a caller without the answer
  grant before the handler runs, so that refusal writes no row.

The CLI and Vantage use these routes:

```sh
harvest agents answer "$EXEC" approval tool_approval:0:1:write_1 \
  --payload-json '{"verdict":"approve"}'
harvest agents answer --by-id support_agent ticket-42 authorization \
  tool_authorization:0:0:0:c1 --payload-json '{"outcome":"connected"}'
```

On the workflow detail page, an admin session answers with the "Answer
agent wait" form.

## 3. The answer grant

The answer grant is the `admin` scope, or a custom role that names the
route of the kind. The routes are in `audit::ADMIN_SCOPE_ROUTES`, so a
`mutate` token and the built-in `harvest-operator` role get `403` there.
The Vantage answer form `POST /ui/workflows/{id}/agent-answers/{kind}`
needs the `admin` scope too. A `mutate` token and `harvest-operator` get
`403` there as well.

- **An API token has a scope only, never a role.** A relay that
  authenticates with a token therefore needs an `admin` token. An `admin`
  token can also mint tokens, so keep it as narrow in use as you can.
  Open question 29 of the design asks for a narrower token.
- **A relay that needs a narrow grant authenticates through the role
  layer**, for example with a session that carries its role. Give it a role
  that names the routes of one kind only.

Two example roles:

```rust
use autumn_harvest_plugin::roles::{HarvestRole, HarvestRoles};

let roles = HarvestRoles::builder()
    .builtin_roles()
    // A chat bot that relays "Approve this?" decisions.
    .role(
        HarvestRole::new("agent-approver")
            .allow_route("POST /workflows/{id}/agent-answers/approval/{signal_name}")
            .allow_route(
                "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}",
            ),
    )
    // A connect page that reports "the user connected the account".
    .role(
        HarvestRole::new("agent-connect-relay")
            .allow_route("POST /workflows/{id}/agent-answers/authorization/{signal_name}")
            .allow_route(
                "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}",
            ),
    )
    .build()?;
```

`agent-connect-relay` cannot send an approval `Edit`. `agent-approver`
cannot end a connect wait. Turn the layer on with
`HarvestPlugin::with_roles(roles)`.

A role that names only the API answer routes cannot use the Vantage form.
That form needs an admin session or an `admin` token. Such a role uses the
API or the CLI.

Under `api_with_auth` with no role layer, your own middleware decides who
reaches an admin route. A [`HarvestAuthorizer`](../security-posture.md#authorizer-hook-issue-1803)
sees the route class, the method and the path. So it can deny the answer
routes to a caller that must not answer. Deny the Vantage path
`/ui/workflows/{id}/agent-answers/{kind}` too.

## 4. Reserved workflow type — BEHAVIOR CHANGE

`autumn_harvest_agent::RESERVED_WORKFLOW_TYPES` holds `agent_compensation`.
A later phase of the design adds that workflow. The name is reserved now,
so no app adopts it first.

A generic start ingress refuses the type with `403` and the error code
`reserved_workflow_type`:

- Postgres: start, signal-with-start, update-with-start, `batch_start`,
  schedule create and update, rerun, fork, the DAG trigger and the
  completion trigger create route;
- SQLite: start, signal-with-start, schedule create and update, and the
  DAG trigger. The webhook and connector triggers refuse the type too.

Each refusal writes one failed audit row, with these exceptions. The
completion trigger create route has no audit operation, so its refusal
writes no row. The SQLite webhook and connector triggers have no request
context, so their refusals write no row either.

The MCP tool list leaves the type out, with a warning log. An app with its
own workflow named `agent_compensation` should rename it. No management
API route, MCP tool or schedule create can start it any more. A start from
app code through the engine still works.

## 5. Reserved idempotency keys — BEHAVIOR CHANGE

An answer route stores a caller key `K` as
`agent_answer:{len}:{signal_name}:K`, where `len` is the byte length of the
signal name. Each generic ingress that takes a key refuses a key that
starts with `agent_answer:` with `400`, as it refuses `conn:`. A client that
sends its own keys under that prefix must pick another prefix.

## 6. New audit and CI checks — NO ACTION

- The audit operation `workflow.agent_answer` is new. An audit export
  receiver that keeps a list of operations should add it.
- `cargo xtask audit signal-send-sites` runs in the `lint` job of this
  repository. It does not run in your app.

## Related

- [`docs/agent-adapter.md`](../agent-adapter.md) section 5: approvals and
  connect waits.
- [`docs/management-api.md`](../management-api.md#agent-answers-issue-2972):
  the answer routes.
- [`docs/security-posture.md`](../security-posture.md#custom-roles): custom
  roles.
- [`docs/runbooks/audit-trail.md`](../runbooks/audit-trail.md): find an
  answer or a forge attempt.
