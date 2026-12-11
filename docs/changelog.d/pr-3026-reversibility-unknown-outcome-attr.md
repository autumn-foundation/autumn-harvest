## Agent: list the runs with a pending entry by `agent_unknown_outcome` (issue #3026)

Part of epic #2972, phase 2 ("the unknown outcome"), sections 5.5 and 6.2
of `docs/design/DESIGN-2972-2-unknown-outcome.md`. Workflow code cannot
read its own search attributes, so an operator had no way to find a run
that waits for a reconcile answer.

- New constant `UNKNOWN_OUTCOME_ATTR` (`agent_unknown_outcome`), exported
  from the crate root beside `AUTHORIZATION_ATTR` and from
  `reversibility`.
- A run sets it to `true` when its pending map gains a tool, and removes it
  when the map becomes empty. An overflow flag keeps it until `clear_all`.
  An ask-once state keeps it until the approval of the next call.
- A durable agent sets it again from its state at each op, so each run
  after a continue-as-new carries it.
- A list query finds the run on Postgres (`list_running_with_search_attrs`)
  and on SQLite (`ExecutionFilter::search_attribute`).

The upsert appends no event, so replay does not change. There is no new
`WorkflowEvent` variant, no migration, no SQL and no new patch id.
`Enforce` stays refused until #3031. Tests: `tests/agent_reversibility.rs`
(modules `pending_gate` and `pending_state`) and
`tests/agent_reversibility_postgres.rs`, with a strict replay of each
SQLite run.
