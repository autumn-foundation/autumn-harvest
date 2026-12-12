## Agent: undo answer routes (issue #3045)

Part of epic #2972, phase 3 ("compensation"). A live run reads a
`tool_undo:` signal before its next turn (issue #3041). That prefix is
reserved, so no generic signal ingress delivers it. This change adds the
routes that deliver it, under the reserved signal namespace of hub section
1.6. Record section 5.4 of `docs/design/DESIGN-2972-3-compensation.md`
holds the rules.

- `AnswerKind::Undo` has the route segment `undo` and accepts `tool_undo:`
  only. No answer kind accepts `undo_request:`.
- New routes, on Postgres and on SQLite:
  `POST /workflows/{id}/agent-answers/undo/{signal_name}` and
  `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}`.
  `audit::AGENT_ANSWER_ROUTES` now holds ten routes.
- Each route takes `require_admin` as a route layer, so it needs the answer
  grant. A `mutate` token and a role that names only the approval routes
  get `403`.
- The route decodes an `UndoRequest` and sets `requested_by` to the audit
  actor, over any value that the client sent. A body that does not decode
  gets `400` `undecodable_answer`. A name of another kind gets `400`
  `answer_kind_mismatch`. That includes an `undo_request:` name, on the
  `undo` route and on the `authorization` route.
- Each request writes one `workflow.agent_answer` audit row, as the other
  answer routes do.
- `harvest agents answer` takes the kind `undo`. The workflow detail page
  of Vantage has an "Undo call" button. The API contract and both OpenAPI
  documents list the routes.

`AnswerKind` gained a variant, so an exhaustive match of it in app code
fails to compile until it handles `Undo`.

No migration, no new `WorkflowEvent` variant and no new recorded byte. A
run with no opt-in ignores a `tool_undo:` signal, as before.

Tests: `tests/reserved_signal_namespaces/undo.rs` proves the grant, the
`400` cases and the actor stamp on Postgres. It also runs an agent whose
forged `tool_undo` on each generic route gets `403` and reaches no
registry, and whose route undo reaches the registry before the next turn.
`tests/custom_roles.rs` proves the role grant.
`tests/sqlite_plugin/reserved_parity.rs` proves the routes on SQLite, and
`tests/sqlite_plugin/builtin_undo.rs` restores a state memory edit of a
durable agent through the route.
