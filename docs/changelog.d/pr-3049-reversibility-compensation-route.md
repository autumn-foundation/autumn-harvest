## Agent: post-terminal undo route (issue #3049)

Part of epic #2972, phase 3 ("compensation"). The `agent_compensation`
workflow undoes calls of a run tree after its root ended (issue #3048). Its
type and the `undo_request:` prefix are reserved, so no generic route
reaches it. This change adds the management API route that starts it.
Record section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
rules.

- New route, on Postgres and on SQLite:
  `POST /workflows/{id}/agent-compensation`. The id is the root execution,
  and the body is a `TreeUndoRequest`. `audit::AGENT_COMPENSATION_ROUTE`
  names it.
- The route is `Mutating`, in `audit::ADMIN_SCOPE_ROUTES`, and takes the
  admin gate as a route layer. So it needs the answer grant. A `mutate`
  token and the `harvest-operator` role get `403`. A custom role that names
  the route passes.
- The route calls signal-with-start with `allow_duplicate`, the business id
  `agent_compensation:{root}` and the signal `undo_request:tree`. A request
  attaches to the run in flight with `200`, or starts a fresh run with
  `201`.
- The route sets `requested_by` to the audit actor, over any value that the
  client sent. Each request writes one `workflow.agent_answer` audit row.
- A body that does not decode gets `400` `undecodable_answer`. A body that
  names no valid call gets `400` `invalid_undo_request`. An unknown root
  gets `404`. A child run gets `400` `not_root`.
- `reversibility::tree_request_refusal` and `reversibility::NOT_ROOT` are
  new public items of `autumn-harvest-agent`.
- The API contract and both OpenAPI documents list the route.

Fix of #3048: the admission of `agent_compensation` accepted a child run as
the root. A second compensation run of one tree holds a second fold, so a
token could compensate twice. The admission now refuses such a root with
the open code `not_root`, and each token stays open.

The Postgres generic signal-with-start handler now calls an inner
function past its reserved-type check. Its behaviour does not change.

No migration, no new `WorkflowEvent` variant, no new SQL and no new
recorded byte. A run with no opt-in records nothing new.

Tests: `tests/reserved_signal_namespaces/compensation.rs` proves the grant,
the `400` and `404` cases, one run per tree, the actor stamp and the audit
rows on Postgres. A generic forge of the type or the signal gets `403`. A
fork and a rerun of a live compensation run get `403`
`reserved_workflow_type`. `tests/custom_roles.rs` and
`tests/sqlite_plugin/auth_parity.rs` prove the role grant.
`tests/sqlite_plugin/reserved_parity.rs` starts a compensation on SQLite.
