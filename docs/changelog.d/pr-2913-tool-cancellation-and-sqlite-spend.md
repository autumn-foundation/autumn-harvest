## Agent tool cancellation, the SQLite mesh spend read and budget caps on cache hits (issue #2913)

Reported by Aria (@sorcerai) in #2801, and fixed fresh on `trunk-dev`.

**The sandbox tool follows its activity.** `ToolContext` gains two fields:
`cancel`, a `CancellationToken`, and `deadline`, the end of the attempt.
`ToolContext::time_left` reads the time left. The `agent_tool_call`
activity fills both. It polls `ActivityContext::check_cancellation` every
25 ms, as the engine sandbox activity does, and fires the token on a cancel
or a lost lease. A failed read of the task row is not a cancellation. The
run is never dropped, so a cancelled tool keeps its cleanup time.
`AgentHarness::tool_call_with` takes the token and the deadline.
`AgentHarness::tool_call` keeps its signature and passes neither.
`SandboxTool` hands both to `SandboxRuntime::run_with`. A cancelled run
stops with its cleanup grace, and a run that cannot finish before the
deadline is refused. The SQLite backend registers the tool call as a closure
with no activity context, so there the token never fires.

**Breaking:** `ToolContext` has two new public fields and no longer derives
`PartialEq` or `Eq`, because a token has no equality. A struct literal must
add the fields. Build a context with the new `ToolContext::new(run_id,
call_id)` and `..` instead. `tokio-util` is now a plain dependency of
`autumn-harvest-agent`; the `sandbox` feature no longer adds it.

**The SQLite spend read is one statement.** `sqlite::LedgerSpend` read every
run of the mesh into a set, then every ledger row since the window start
into memory, before each model turn of a mesh with a budget. It now calls
`SqliteReader::llm_spend_for_search_attribute`, one `JOIN` and `SUM`. The
semantics match Postgres: rows at or after `since`, no upper bound, child
runs included, totals capped at `i64::MAX`. `SUM` raises an error on an
integer overflow, so each column is summed in a high and a low 32-bit half
and joined in 128 bits. The `recorded_at` index drives the join; a test
reads `EXPLAIN QUERY PLAN` to guard it. A new Ledger profile covers the
query.

**A spent budget lets a cache hit through.** The run and tenant LLM budget
check and the mesh budget check ran before the response cache lookup. So a
spent cap refused a turn that the cache could answer at no cost. Both checks
now run only before a live model call, including the fallback call when a
cached turn exceeds the result cap. A refused turn still calls no model, so
a retry pays nothing. Mark chose this behaviour for every harness, with no
setting. `docs/agent-adapter.md` described the old order, and now describes
the new one.
