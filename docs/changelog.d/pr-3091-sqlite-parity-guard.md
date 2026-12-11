## SQLite: a parity guard keeps the gaps from growing (issue #2942)

Part of epic #2019. CI now fails when a Postgres feature ships without its
SQLite port. Each SQLite gap is in an allow list with its child issue. A
list only shrinks. A stale entry fails its test, and
`cargo xtask audit parity-gaps --base` fails the `lint` job on a branch
that adds an entry.

- The runtime refusals of workflow, activity and schedule options read one
  table each. A census destructures each option struct with no `..`, so a
  new field does not compile until it has a class. An ignored field is a
  gap. The list is `RUNTIME_GAPS`.
- The plugin lists each option that the SQLite build checks. A new refused
  option must be in `OPTION_GAPS`. The list keys an option by its name, so
  a new wording of its reason is not a new gap.
- A test boots the SQLite plugin and calls each route of the Postgres
  router. A `501` or a `405` must be in `ROUTE_GAPS`.
- The conformance suite runs a scenario for each `#[dag]` feature on both
  backends. One scenario can cover several features. Each command
  rejection on SQLite is in `COMMAND_GAPS` or in `POSTGRES_RULES`, the
  shapes that Postgres also refuses.

Each allow-list entry and each plugin option refusal cites its child issue.

The DAG scenarios found one difference. SQLite recorded the queue `""` for
a DAG task with no queue, and Postgres records `default`. SQLite now
records `default` too.

This change adds no `WorkflowEvent` variant and no migration.

Test evidence: the parity tests of `autumn-harvest-sqlite` and of the
plugin, `route_parity` in `tests/sqlite_plugin.rs`, the coverage guards of
the conformance suite, the DAG scenarios on Postgres 16 and SQLite with
`ReplaySucceeded` on both histories, the `empty_queue_tests` unit test, and
`cargo xtask audit parity-gaps --self-test`.
