## Agent: read the reversibility mode at run start and at each op (issue #2997)

Part of epic #2972, phase 1 ("Shadow"). A run that opts in now reads its
reversibility mode once, behind the new `agent_reversibility` patch. A run
with no opt-in asks nothing and records the same bytes as before. No
decision changes yet: later phase 1 changes read the mode.

- **The ceiling.** `AgentHarness::reversibility_ceiling(mode)` sets the
  highest mode that a run of the worker may use. The default is `Off`. The
  builder refuses `Enforce` with `CeilingRefused::EnforceNotYet` until
  issue #3031 lands, and refuses `Unknown` always.
- **The five steps** of section 2.1 of `docs/design/DESIGN-2972.md` run at
  `drive()` start and in `open_op` at each durable op start: the signal
  probe `agent.reversibility.probe`, the `agent_reversibility` patch, the
  side effect `agent.reversibility.mode`, the recorded mode and the value
  patches. The side effect records `effective(opt_in, ceiling)`, the lower
  rank of the two. `None` and `Some(Off)` ask nothing. An `Unknown` opt-in
  takes the ceiling. A recorded mode that the binary does not know fails
  the workflow task through the contained-panic path (hub M7).
- **The opt-in.** An `agent_loop` run reads `AgentTask.reversibility`. A
  durable op reads `AgentProfile.reversibility`. A fan-out child and a draw
  take the mode of their parent task and ask no value patch.
- **The vocab.** `vocab` is 1 plus the leading run of the
  `agent_reversibility_value_<name>` patches that pass. Phase 1 adds no
  enum value, so the list is empty and the vocab is 1.
- **The tree.** `Tree.mode` holds the mode and the vocab that the run or
  the op read. The segment task carries the mode when it is not `Off`.
  `child_task` copies it only then, so a child of a run with no opt-in
  keeps its old input bytes. `attended` and `waivers` stay the defaults
  until issue #3001.
- **SQLite.** `SqliteRuntime::insert_shared_state` adds one value to the
  app state and keeps the others. `autumn_harvest_agent::sqlite::register`
  uses it, so the workflow reads the ceiling of the harness. On Postgres
  and under `HarvestPlugin`, `register` already installs the harness as
  state.

An in-flight run at the deploy meets no marker where the patch asks, so it
stays `Off`. Raise the ceiling, and set the opt-in, only after the workers
of the previous release drain.

No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
migration and no SQL. The opted-in run records one `patch:` marker and one
side effect, both existing event kinds.

Tests: `tests/agent_reversibility.rs` replays a pinned history from
`trunk-dev` (`tests/fixtures/pre_2997_history.json`) strictly on a worker
with a `Shadow` ceiling. It holds an `agent_loop` run and an `agent` op,
each with no opt-in and with a `Shadow` opt-in, each with an approved call
and a fan-out of two children. A fresh run with no opt-in records no marker
and starts its children with the pinned input bytes. An opted-in run
records the mode once and its children take it. A history whose mode is
unknown fails with a contained panic. Unit tests cover the effective mode,
the vocab, the ceiling refusal and the `child_task` copy rule. The SQLite
integration tests cover `insert_shared_state`.
