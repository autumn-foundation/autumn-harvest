## Docs — a reversibility guide and a runnable undo example

`docs/reversibility.md` is a new how-to guide. It compares `Saga`, DAG
compensation and agent undo tokens, then shows how to write a tool that can
be undone, how to roll out `RevMode::Enforce` and how to undo a call. Section
29 of `docs/agent-adapter.md` stays the reference.

The new example `undo_agent_write` (autumn-harvest-agent) runs offline on
SQLite. Its four acts are an undo in a live run, the point of no return, an
undo after the run ended and a conflict with another writer. Each act checks
its price and its undo status. CI runs the example. Its tests run the fence
conformance kit on the example tool and compare the output with the guide.
The Rust fences of the guide compile as doctests. No engine code changes.
