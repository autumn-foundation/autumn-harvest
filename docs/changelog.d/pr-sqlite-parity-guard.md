## A parity guard keeps the SQLite gaps from growing

CI now fails when a Postgres feature ships without its SQLite port. Each
SQLite gap is in an allow list with its issue. A list only shrinks:
`cargo xtask audit parity-gaps --base` fails the `lint` job on a branch that
adds an entry.

- The runtime refusals of workflow, activity and schedule options read one
  table each. A census destructures each option struct with no `..`, so a
  new field does not compile until it has a class. An ignored field is a gap.
- The plugin lists each option that the SQLite build checks. A new refused
  option must be in `OPTION_GAPS`.
- A test boots the SQLite plugin and calls each route of the Postgres
  router. A `501` or a `405` must be in `ROUTE_GAPS`.
- The conformance suite runs a scenario for each `#[dag]` feature on both
  backends. Each command rejection on SQLite is a gap or a rule that
  Postgres also enforces.

The DAG scenarios found one difference. SQLite recorded the queue `""` for
a DAG task with no queue, and Postgres records `default`. SQLite now
records `default` too.

Each refusal now cites its child issue of the SQLite epic. No
`WorkflowEvent` variant and no migration.
