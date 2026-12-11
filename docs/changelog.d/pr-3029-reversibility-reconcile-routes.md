## Agent: reconcile answer routes (issue #3029)

Part of epic #2972, phase 2 ("the unknown outcome"). The pending gate of
issue #3024 waits for a `tool_reconcile:` answer. That prefix is reserved,
so no generic signal ingress delivers it. This change adds the routes that
deliver it, under the reserved signal namespace of hub section 1.6.

- `AnswerKind::Reconcile` has the route segment `reconcile` and accepts
  `tool_reconcile:` only.
- New routes, on Postgres and on SQLite:
  `POST /workflows/{id}/agent-answers/reconcile/{signal_name}` and
  `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}`.
  `audit::AGENT_ANSWER_ROUTES` now holds eight routes.
- Each op of a durable agent folds the answers of every pending entry at
  its start. An answer that arrives while the agent is idle then survives
  the next continue-as-new, also when no op calls the tool.
- Each route takes `require_admin` as a route layer, so it needs the answer
  grant. A `mutate` token and a role that names only the approval routes
  get `403`.
- The route decodes a `ReconcileAnswer` and sets `answered_by` to the audit
  actor, over any value that the client sent. An undecodable body, and a
  verdict other than `landed`, `not_landed` or `clear_all`, get `400`
  `undecodable_answer`. A name of another kind gets `400`
  `answer_kind_mismatch`.
- Each request writes one `workflow.agent_answer` audit row, as the other
  answer routes do.
- `harvest agents answer` takes the kind `reconcile`. The workflow detail
  page of Vantage has an "Answer reconcile" button. The API contract and
  both OpenAPI documents list the routes.

No migration, no new `WorkflowEvent` variant and no new recorded byte. A
run that never holds a pending entry records the same history as before.

Tests: `tests/reserved_signal_namespaces/answers.rs` proves the grant, the
`400` cases, the actor stamp and a Postgres run whose forged generic answer
gets `403` while its entry stays, and whose route answer lifts it.
`tests/custom_roles.rs` proves the role grant.
`tests/sqlite_plugin/reserved_parity.rs` and
`tests/sqlite_plugin_agent.rs` prove the same on SQLite.
