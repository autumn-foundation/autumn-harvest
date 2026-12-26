## Fix: a restarted undo never runs an uncertain inverse twice (issue #2975)

A run of `agent_compensation` could end after an inverse landed and before its
result was recorded, for example when the worker died and the run was then
terminated. The next request for the same tree started a fresh run. Its
admission read recorded statuses only, so the token looked untouched, and an
inverse that is not idempotent ran a second time.

The admission now also reads each `agent_tool_compensate` of an earlier run
that has no recorded result. Its token gets `InDoubt`. The run stops the pass
there and leaves the token to a person. An inverse that the tool declares
idempotent under the undo key (`UndoToken::with_idempotent_inverse`) runs
again. Postgres and SQLite share the rule.

`kernel::count_attempt` is new, and `kernel::token_undoable` takes the count of
unfinished attempts and whether the inverse is idempotent. A caller of
`token_undoable` outside the crate must pass both. Verus proves that an
unfinished attempt in any earlier run admits no inverse that is not idempotent
(V20).

No `WorkflowEvent` variant, migration or query is new. Tests cover the lost
result on both backends, the idempotent inverse on SQLite, and the kernel table.
