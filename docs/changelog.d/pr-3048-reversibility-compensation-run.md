## Agent: serialize post-terminal undo in one `agent_compensation` run per tree (issue #3048)

Part of epic #2972, phase 3 ("compensation"). Record sections 4, 5.4, 6,
7 and 8 of `docs/design/DESIGN-2972-3-compensation.md`.

**The workflow.** `agent_compensation` ships under the reserved name of
#2979. One run serves one tree, under the business id
`agent_compensation:<root>` (O18). `postgres::undo_tree` and
`sqlite::undo_tree` send a `TreeUndoRequest` through signal-with-start
with `AllowDuplicate`, so concurrent requests attach to one run. The
post-terminal route of #3049 calls the same helper. The search attribute
`agent_compensation_of` names the root. Input, history and report hold
refs, statuses and timestamps only.

**Admission (V21).** The new activity `agent_compensation_admit` reads
the tree through the sealed undo source. It refuses a root that still
runs, a root that continued as new or moved shards, and a durable agent.
It admits only a token of a unit that stayed open to the end of its run,
with a bound after the clock. The source run names those tokens in the
new field `AgentReport.open_undos`. A run with no report admits nothing.
The admission folds the statuses of every earlier run of the tree, so a
restart compensates no token twice. A compensate that failed for good
reads `InDoubt`.

**The window (#3033).** The run waits on `undo_request:tree` up to the
latest admitted bound. At the close the new activity
`agent_compensation_close` deletes the remote copies of each open call,
and the run records `Expired` for it. After 64 compensations the run
continues as new and carries its fold.

**Engine.** `execution::list_runs_by_workflow_id` lists the runs of one
business id. It is index-backed and has a Ledger profile. SQLite pages
the existing execution list.

**Kernel and proof.** `kernel::root_undoable` and
`kernel::token_undoable` are mirrored in
`formal/verus/src/agent_reversibility.rs` (V21).

**Breaking.** A struct literal of `AgentReport` must add
`open_undos: Vec::new()`, or use `..`. A run with no opt-in records the
same bytes: the field is empty and not serialized. No migration and no
new `WorkflowEvent` variant.

Tests: `tests/agent_reversibility.rs` mods `compensation_run` and
`remote_copy`; `reversibility/compensation_tests.rs`;
`tests/agent_reversibility_postgres.rs`.
